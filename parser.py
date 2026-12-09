from collections import defaultdict
from datetime import datetime, timedelta, timezone
import html as html_lib
import json
import os
import re
import subprocess
import tempfile
import time
import urllib.request

ALERTS_BASE = "https://alerts.energy/odeska-oblast/dtek-oblenergo"

TG_SOURCES = [
    {"name": "tg_Sila_GO", "url": "https://t.me/s/Sila_GO"},
    {"name": "tg_xydessa", "url": "https://t.me/s/xydessa"},
    {"name": "tg_svet_odesaa", "url": "https://t.me/s/svet_odesaa"},
]

BACKUP_TG_SOURCES = [
    {"name": "backup_tg_svet_odessaa", "url": "https://t.me/s/svet_odessaa"},
    {"name": "backup_tg_odesa_svitlo_svet1", "url": "https://t.me/s/odesa_svitlo_svet1"},
    {"name": "backup_tg_dtek_odessa_info", "url": "https://t.me/s/dtek_odesa_info"},
    {"name": "backup_tg_odessa_svitlo", "url": "https://t.me/s/odessa_svitlo"},
]

WATER_TG_SOURCES = [
    {"name": "tg_infoxvodokanal", "url": "https://t.me/s/infoxvodokanal"},
]

ALL_QUEUES = [
    "1.1",
    "1.2",
    "2.1",
    "2.2",
    "3.1",
    "3.2",
    "4.1",
    "4.2",
    "5.1",
    "5.2",
    "6.1",
    "6.2",
]

LIGHT_RE = re.compile(
    r"(світл|свет|дтек|дтэк|черг|очеред|відключ|отключ|графік|график|gpv|оновлен|зміни)",
    re.I,
)

UPDATE_HEADER_RE = re.compile(
    r"(оновлен\w*\s+графік|зміни\s+для\s+черг|актуал\w*\s+графік|обновлен\w*\s+графік|новий\s+графік|экстрен|екстре)",
    re.I,
)

EMERGENCY_ON_RE = re.compile(
    r"(?:екстрені\s+відключення|экстренные\s+отключения|аварійні\s+відключення|аварийные\s+отключения|графіки\s+не\s+діють|графики\s+не\s+действуют|введено\s+екстрені|введены\s+экстренные)",
    re.I,
)

EMERGENCY_OFF_RE = re.compile(
    r"(?:екстрені\s+відключення\s+скасовано|экстренные\s+отключения\s+отменены|повертаємося\s+до\s+графік|возвращаемся\s+к\s+график|скасовано\s+екстрені|отменены\s+экстренные)",
    re.I,
)

NO_OUTAGE_RE = re.compile(
    r"(без\s+відключ\w*|без\s+отключ\w*|відключ\w*\s+немає|отключ\w*\s+нет|світло\s+є\s+весь\s+день)",
    re.I,
)

QUEUE_LIST_RE = re.compile(
    r"(?:черг[аиуі]|очеред[ьи]|групп[аы]|gpv)?\s*([1-6]\.[12](?:\s*(?:,|та|і|й|&|/|;|\s+)\s*[1-6]\.[12])*)",
    re.I,
)

TIME_RANGE_RE = re.compile(
    r"(?:з|с|від)?\s*([01]?\d|2[0-4])[:\.]([0-5]\d)\s*(?:[-–—~]|до|по)\s*([01]?\d|2[0-4])[:\.]([0-5]\d)",
    re.I,
)

HOUR_SLOT_RE = re.compile(
    r"\b([01]?\d|2[0-3])[:\.]([0-5]\d)\s*[-–—]\s*([01]?\d|2[0-4])[:\.]([0-5]\d)\b[^\n.;]{0,90}"
)

TOMORROW_HEADER_RE = re.compile(
    r"(графік\w*\s+на\s+завтра|на\s+завтра\s*,?\s*\d{1,2}[\./]\d{1,2}|відключ\w*\s+на\s+завтра)",
    re.I,
)

DATE_IN_POST_RE = re.compile(r"\b(\d{1,2})[\./](\d{1,2})(?:[\./](20\d{2}))?\b")

# Городские объявления: Свет (районные ремонты/аварии), Вода, Газ
POWER_NOTICE_RE = re.compile(
    r"(?:приморськ\w*|київськ\w*|пересипськ\w*|хаджибейськ\w*|одеськ\w*\s+район\w*|ремонт\w*\s+роб\w*|планов\w*\s+ремонт\w*|аварійн\w*\s+відключ\w*|укренерго|екстрені\s+відключ\w*|экстренные\s+отключ\w*)",
    re.I,
)
WATER_NOTICE_RE = re.compile(
    r"(?:інфоксводоканал|водопостачан\w*|відключення\s+води|отключени\w*\s+воды|отключение\s+воды|без\s+води|без\s+воды|ремонт\w*\s+водопровод\w*|аварійн\w*\s+відключення\s+води)",
    re.I,
)
GAS_NOTICE_RE = re.compile(
    r"(?:одесагаз|газопостачан\w*|відключення\s+газу|отключени\w*\s+газа|отключение\s+газа|без\s+газу|без\s+газа|газорозподіл\w*)",
    re.I,
)
PROMO_LINE_RE = re.compile(
    r"(?:підписатис\w*|подписаться|присоединиться|дивитись\s+графіки|смотреть\s+графики|t\.me/|https?://|@[\w_]{4,}|надіслати\s+новину|прислать\s+новость|реклама)",
    re.I,
)


def log_msg(level, message):
  print(f"[{level}] {message}")


def get_kyiv_now():
  return datetime.now(timezone(timedelta(hours=2)))


def is_post_for_today(text, now_dt, post_dt=None):
  """Отсекает посты про завтрашний день, посты с явной чужой датой и слишком старые публикации."""
  if post_dt is not None:
    age_hours = (now_dt - post_dt).total_seconds() / 3600.0
    if age_hours > 20 or post_dt.date() < now_dt.date():
      return False

  if not text:
    return post_dt is not None and post_dt.date() == now_dt.date()

  head = "\n".join(text.splitlines()[:8])
  if TOMORROW_HEADER_RE.search(head):
    return False

  today_d, today_m = now_dt.day, now_dt.month
  dates_found = DATE_IN_POST_RE.findall(head)
  if dates_found:
    valid_dates = []
    for d_str, m_str, _ in dates_found:
      d_i, m_i = int(d_str), int(m_str)
      if 1 <= d_i <= 31 and 1 <= m_i <= 12:
        valid_dates.append((d_i, m_i))
    if valid_dates and (today_d, today_m) not in valid_dates:
      return False
  return True


UA_MONTHS_MAP = {
    "січ": 1, "січня": 1, "січень": 1,
    "лют": 2, "лютого": 2, "лютий": 2,
    "бер": 3, "березня": 3, "березень": 3,
    "квіт": 4, "квітня": 4, "квітень": 4,
    "трав": 5, "травня": 5, "травень": 5,
    "черв": 6, "червня": 6, "червень": 6,
    "лип": 7, "липня": 7, "липень": 7,
    "серп": 8, "серпня": 8, "серпень": 8,
    "вер": 9, "вересня": 9, "вересень": 9,
    "жовт": 10, "жовтня": 10, "жовтень": 10,
    "лист": 11, "листопада": 11, "листопад": 11,
    "груд": 12, "грудня": 12, "грудень": 12,
}

UA_DATE_SPAN_RE = re.compile(
    r"\b(\d{1,2})(?:\s*[-–—]\s*(\d{1,2}))?\s+(січ\w*|лют\w*|бер\w*|квіт\w*|трав\w*|черв\w*|лип\w*|серп\w*|вер\w*|жовт\w*|лист\w*|груд\w*)(?:\s+(20\d{2}))?",
    re.I,
)


def is_notice_text_outdated(text, now_dt):
  """
  Возвращает True только если в объявлении найдены даты и ВСЕ они строго раньше сегодняшнего дня.
  Если есть хотя бы одна сегодняшняя или будущая дата (например, ВКЛЮЧЕНИЕ: 09.12.2026) — пост актуален.
  """
  if not text or now_dt is None:
    return False
  today_date = now_dt.date()
  cur_year = now_dt.year
  extracted_dates = []

  for m in UA_DATE_SPAN_RE.finditer(text):
    d1 = int(m.group(1))
    d2 = int(m.group(2)) if m.group(2) else d1
    mon_raw = (m.group(3) or "").lower()
    yr = int(m.group(4)) if m.group(4) else cur_year

    month_num = None
    for prefix, m_idx in UA_MONTHS_MAP.items():
      if mon_raw.startswith(prefix):
        month_num = m_idx
        break
    if not month_num:
      continue

    max_day = max(d1, d2)
    try:
      end_dt = now_dt.replace(year=yr, month=month_num, day=max_day).date()
      extracted_dates.append(end_dt)
    except ValueError:
      continue

  for m in DATE_IN_POST_RE.finditer(text):
    d_i = int(m.group(1))
    m_i = int(m.group(2))
    yr = int(m.group(3)) if m.group(3) else cur_year
    if 1 <= d_i <= 31 and 1 <= m_i <= 12:
      try:
        dt_cand = now_dt.replace(year=yr, month=m_i, day=d_i).date()
        if abs((today_date - dt_cand).days) <= 60:
          extracted_dates.append(dt_cand)
      except ValueError:
        continue

  if not extracted_dates:
    return False

  if any(d >= today_date for d in extracted_dates):
    return False

  return True


def clean_notice_text(raw_text):
  """Убирает рекламные хвосты, призывы подписаться и лишние ссылки из текста объявления."""
  if not raw_text:
    return ""
  kept_lines = []
  for line in raw_text.splitlines():
    s = line.strip()
    if not s:
      continue
    if PROMO_LINE_RE.search(s):
      continue
    s = re.sub(r"^[➡️👉🔹🔸⚡💧🔥💡📢❗⚠️•\-–—]+\s*", "", s).strip()
    if len(s) < 3:
      continue
    kept_lines.append(s)

  cleaned = "\n".join(kept_lines).strip()
  return cleaned[:4000]


def classify_notice(text, default_category=None):
  """Определяет категорию городского объявления ('power', 'water', 'gas') или None."""
  if not text or len(text) < 25:
    return None

  if default_category == "water":
    if re.search(r"(?:вод|водоканал|водопостач|адрес|вул\.|пров\.|відключ|отключ|ремонт)", text, re.I):
      return "water"
    return None

  if WATER_NOTICE_RE.search(text):
    return "water"
  if GAS_NOTICE_RE.search(text):
    return "gas"

  queues_mentioned = len(set(re.findall(r"\b[1-6]\.[12]\b", text)))
  if queues_mentioned < 4 and POWER_NOTICE_RE.search(text):
    if re.search(r"(?:світл|свет|електроенерг|відключ|отключ|ремонт|дтек|укренерго)", text, re.I):
      return "power"

  return None


def collect_notice_from_entry(entry, source_label, notices_bucket, now_dt, default_category=None):
  """Проверяет пост Telegram за последние 24 часа и добавляет очищенное городское объявление."""
  post_dt = entry.get("dt")
  if post_dt is not None:
    age_hours = (now_dt - post_dt).total_seconds() / 3600.0
    if age_hours > 24 or age_hours < -2:
      return

  raw_txt = entry.get("text") or ""
  if is_notice_text_outdated(raw_txt, now_dt):
    return
  cleaned = clean_notice_text(raw_txt)
  if is_notice_text_outdated(cleaned, now_dt):
    return
  category = classify_notice(cleaned, default_category=default_category)
  if not category:
    return

  lines = [ln.strip() for ln in cleaned.splitlines() if ln.strip()]
  if not lines:
    return

  first_line = lines[0]
  if first_line.endswith(":") and len(lines) > 1:
    combined_head = f"{first_line} {lines[1]}"
    if len(combined_head) <= 115:
      title = combined_head
    else:
      cut = combined_head[:115].rsplit(" ", 1)[0].strip()
      title = (cut or combined_head[:115].strip()) + "..."
  else:
    sentence_m = re.match(r"^(.{12,115}?[.!?])(?:\s|$)", first_line)
    if sentence_m:
      title = sentence_m.group(1).strip()
    elif len(first_line) > 115:
      cut = first_line[:115].rsplit(" ", 1)[0].strip()
      title = (cut or first_line[:115].strip()) + "..."
    else:
      title = first_line

  time_str = post_dt.strftime("%H:%M") if post_dt is not None else now_dt.strftime("%H:%M")
  ts_val = post_dt.timestamp() if post_dt is not None else now_dt.timestamp()

  notices_bucket.append({
      "category": category,
      "title": title,
      "text": cleaned,
      "time": time_str,
      "source": source_label,
      "_ts": ts_val,
  })


def deduplicate_notices(notices_list, limit=10):
  """Сортирует объявления от свежих к старым и убирает дубли."""
  sorted_items = sorted(notices_list, key=lambda x: x.get("_ts", 0), reverse=True)
  seen_keys = set()
  unique = []
  for item in sorted_items:
    norm_key = re.sub(r"\W+", "", item["text"].lower())[:90]
    if not norm_key or norm_key in seen_keys:
      continue
    seen_keys.add(norm_key)
    unique.append({
        "category": item["category"],
        "title": item["title"],
        "text": item["text"],
        "time": item["time"],
        "source": item["source"],
    })
    if len(unique) >= limit:
      break
  return unique


def evaluate_emergency_status(entries, now_dt, current_best):
  """Отслеживает самые свежие сообщения об экстренных отключениях (ГАВ/СГАВ) по Одессе за последние 5 часов."""
  best = dict(current_best) if isinstance(current_best, dict) else {"active": False, "ts": 0.0, "text": "", "time": "", "source": ""}
  for e in entries[-25:]:
    post_dt = e.get("dt")
    txt = e.get("text") or ""
    if not txt or post_dt is None:
      continue
    age_hours = (now_dt - post_dt).total_seconds() / 3600.0
    if age_hours > 5.5 or age_hours < -1:
      continue
    if not re.search(r"(?:одес|област|дтек|укренерго|світл|свет)", txt, re.I):
      continue
    ts_val = post_dt.timestamp()
    if ts_val < best.get("ts", 0.0):
      continue
    if EMERGENCY_OFF_RE.search(txt):
      best = {
          "active": False,
          "ts": ts_val,
          "text": "",
          "time": post_dt.strftime("%H:%M"),
          "source": "",
      }
    elif EMERGENCY_ON_RE.search(txt):
      cleaned = clean_notice_text(txt)
      first_line = (cleaned.splitlines()[0] if cleaned.splitlines() else "В Одеській області діють екстрені відключення").strip()
      if len(first_line) > 130:
        first_line = first_line[:127].rsplit(" ", 1)[0] + "..."
      best = {
          "active": True,
          "ts": ts_val,
          "text": first_line,
          "time": post_dt.strftime("%H:%M"),
          "source": "Telegram",
      }
  return best


def parse_image_with_gemini(img_bytes, post_text="", now_dt=None):
  """
  Резервный разбор картинки графика через Gemini API, когда в посте нет текстовых интервалов.
  Возвращает (found_hours: dict[q, set[int]], explicit_no_outage: dict[q, int]) или (None, None) при ошибке/отсутствии ключа.
  """
  api_key = os.environ.get("GEMINI_API_KEY", "").strip()
  if not api_key:
    return None, None

  try:
    import base64

    if now_dt is None:
      now_dt = get_kyiv_now()

    b64_img = base64.b64encode(img_bytes).decode("ascii")
    prompt = (
        "Ты парсер графиков отключений света для Одессы (ДТЕК). "
        f"Текущая дата: {now_dt.strftime('%Y-%m-%d')}. "
        "Посмотри на изображение графика и сопутствующий текст поста (если есть). "
        "Определи для очередей 1.1, 1.2, 2.1, 2.2, 3.1, 3.2, 4.1, 4.2, 5.1, 5.2, 6.1, 6.2 "
        "часы гарантированного отключения света (целые числа от 0 до 23, где час H означает интервал H:00-(H+1):00). "
        "Если для очереди указано, что отключений нет — верни для неё пустой список []. "
        "Если график на картинке относится явно к другому дню (не к текущей дате) или на картинке нет графика — верни пустой объект {}. "
        "Отвечай СТРОГО валидным JSON без markdown-оформления вида: "
        '{"queues": {"1.1": [6, 7], "2.1": [14, 15, 16, 17]}, "no_outage": ["3.1"]}'
    )
    if post_text:
      prompt += f"\nТекст поста: {post_text[:400]}"

    payload = {
        "contents": [
            {
                "parts": [
                    {"text": prompt},
                    {
                        "inline_data": {
                            "mime_type": "image/jpeg",
                            "data": b64_img,
                        }
                    },
                ]
            }
        ],
        "generationConfig": {
            "temperature": 0,
            "responseMimeType": "application/json",
        },
    }

    url = f"https://generativelanguage.googleapis.com/v1beta/models/gemini-2.5-flash:generateContent?key={api_key}"
    req = urllib.request.Request(
        url,
        data=json.dumps(payload).encode("utf-8"),
        headers={"Content-Type": "application/json"},
        method="POST",
    )
    with urllib.request.urlopen(req, timeout=25) as resp:
      raw_resp = json.loads(resp.read().decode("utf-8"))

    candidates = raw_resp.get("candidates") or []
    if not candidates:
      return None, None
    parts = ((candidates[0].get("content") or {}).get("parts")) or []
    text_out = "".join(p.get("text", "") for p in parts if isinstance(p, dict)).strip()
    if not text_out:
      return None, None

    cleaned = re.sub(r"^```(?:json)?\s*|\s*```$", "", text_out, flags=re.I | re.S).strip()
    parsed = json.loads(cleaned)
    if not isinstance(parsed, dict):
      return None, None

    found_hours = defaultdict(set)
    explicit_no_outage = defaultdict(int)

    q_map = parsed.get("queues")
    if isinstance(q_map, dict):
      for q, hrs in q_map.items():
        if q in ALL_QUEUES and isinstance(hrs, list):
          for h in hrs:
            if isinstance(h, int) and 0 <= h < 24:
              found_hours[q].add(h)

    no_out = parsed.get("no_outage")
    if isinstance(no_out, list):
      for q in no_out:
        if q in ALL_QUEUES:
          explicit_no_outage[q] += 1

    return found_hours, explicit_no_outage
  except Exception as e:
    log_msg("WARN", f"Gemini fallback error: {type(e).__name__}: {e}")
    return None, None


def fetch_url_text(url, referer=None, timeout=15, retries=2, retry_delay=1.5):
  headers = {
      "User-Agent": (
          "Mozilla/5.0 (Windows NT 10.0; Win64; x64)"
          " AppleWebKit/537.36 (KHTML, like Gecko)"
          " Chrome/125.0.0.0 Safari/537.36"
      ),
      "Accept": "text/html,application/xhtml+xml,application/xml;q=0.9,*/*;q=0.8",
      "Accept-Language": "uk-UA,uk;q=0.9,ru;q=0.8,en;q=0.6",
      "Connection": "close",
  }
  if referer:
    headers["Referer"] = referer

  last_err = None
  for attempt in range(retries):
    try:
      req = urllib.request.Request(url, headers=headers)
      with urllib.request.urlopen(req, timeout=timeout) as resp:
        raw = resp.read()
        try:
          return raw.decode("utf-8")
        except UnicodeDecodeError:
          return raw.decode("utf-8", errors="ignore")
    except Exception as e:
      last_err = e
      if attempt + 1 < retries:
        time.sleep(retry_delay * (attempt + 1))
  raise last_err


def run_tesseract(img_bytes):
  try:
    with tempfile.NamedTemporaryFile(suffix=".jpg", delete=False) as tmp:
      tmp.write(img_bytes)
      tmp_path = tmp.name
    try:
      proc = subprocess.run(
          ["tesseract", tmp_path, "stdout", "-l", "ukr+rus", "--psm", "6"],
          capture_output=True,
          text=True,
          timeout=25,
      )
      if proc.returncode == 0:
        return proc.stdout.strip()
      log_msg("WARN", f"Tesseract exit={proc.returncode}: {proc.stderr.strip()}")
    finally:
      if os.path.exists(tmp_path):
        os.remove(tmp_path)
  except Exception as e:
    log_msg("WARN", f"OCR error: {type(e).__name__}: {e}")
  return ""


def fetch_image_bytes(img_url):
  req = urllib.request.Request(
      img_url,
      headers={
          "User-Agent": "Mozilla/5.0 (Windows NT 10.0; Win64; x64)",
          "Referer": "https://t.me/",
      },
  )
  with urllib.request.urlopen(req, timeout=15) as resp:
    return resp.read()


def parse_tg_datetime(block):
  """Извлекает datetime публикации из <time datetime="..."> в посте Telegram."""
  dt_m = re.search(r'<time[^>]+datetime="([^"]+)"', block, flags=re.I)
  if not dt_m:
    return None
  raw_dt = dt_m.group(1).strip()
  try:
    if raw_dt.endswith("Z"):
      raw_dt = raw_dt[:-1] + "+00:00"
    dt = datetime.fromisoformat(raw_dt)
    if dt.tzinfo is None:
      dt = dt.replace(tzinfo=timezone.utc)
    return dt.astimezone(timezone(timedelta(hours=2)))
  except Exception:
    return None


def extract_tg_message_text_html(block):
  """Извлекает внутренний HTML блока tgme_widget_message_text с учётом вложенных <div>."""
  start_m = re.search(r'<div class="tgme_widget_message_text[^"]*"[^>]*>', block, flags=re.I)
  if not start_m:
    return ""
  pos = start_m.end()
  depth = 1
  for tag_m in re.finditer(r'<(/?)div\b[^>]*>', block[pos:], flags=re.I):
    if tag_m.group(1) == "/":
      depth -= 1
      if depth == 0:
        return block[pos : pos + tag_m.start()]
    else:
      depth += 1
  return block[pos:]


def extract_tg_entries(raw_html):
  """Извлекает последние посты с текстом, временем публикации и ссылками на картинки из t.me/s/."""
  msg_blocks = re.findall(
      r'<div class="tgme_widget_message_bubble".*?(?=<div class="tgme_widget_message_bubble"|$)',
      raw_html,
      flags=re.S | re.I,
  )
  entries = []
  for block in msg_blocks[-25:]:
    post_dt = parse_tg_datetime(block)
    raw_msg_html = extract_tg_message_text_html(block)
    txt = ""
    if raw_msg_html:
      txt = re.sub(r"<br\s*/?>", "\n", raw_msg_html, flags=re.I)
      txt = re.sub(r"</?(?:blockquote|p|div)[^>]*>", "\n", txt, flags=re.I)
      txt = re.sub(r"<[^>]+>", " ", txt)
      txt = html_lib.unescape(txt)
      txt = re.sub(r"[ \t]+", " ", txt)
      txt = re.sub(r"\n\s*\n+", "\n", txt).strip()

    img_urls = []
    for style_m in re.finditer(
        r'class="tgme_widget_message_photo_wrap"[^>]*style="[^"]*background-image:\s*url\([\'\"]([^\'\"]+)[\'\"]\)',
        block,
        flags=re.I,
    ):
      img_urls.append(html_lib.unescape(style_m.group(1)))

    if txt or img_urls:
      entries.append({"text": txt, "images": img_urls, "dt": post_dt})
  return entries


def html_to_clean_text(raw_html):
  text = re.sub(r"<script.*?</script>", " ", raw_html, flags=re.S | re.I)
  text = re.sub(r"<style.*?</style>", " ", text, flags=re.S | re.I)
  text = re.sub(r"</?(?:tr|li|p|div|br|h[1-6])[^>]*>", "\n", text, flags=re.I)
  text = re.sub(r"<[^>]+>", " ", text)
  text = html_lib.unescape(text)
  text = re.sub(r"[ \t]+", " ", text)
  text = re.sub(r"\n\s*\n+", "\n", text)
  return text.strip()


def time_range_to_hours(sh, sm, eh, em):
  """Переводит интервал времени в список часов суток [0..23]."""
  if not (0 <= sh <= 24 and 0 <= sm < 60 and 0 <= eh <= 24 and 0 <= em < 60):
    return []
  start_h = sh + (1 if sm >= 45 else 0)
  if (eh == 0 and em == 0) or (eh == 24 and em == 0):
    end_h = 24
  else:
    end_h = eh + (1 if em >= 30 else 0)
  if end_h <= start_h:
    return []
  return list(range(max(0, start_h), min(24, end_h)))


def parse_alerts_queue_page(raw_html):
  """Разбирает страницу конкретной очереди на alerts.energy."""
  clean = html_to_clean_text(raw_html)
  off_hours = set()
  has_explicit_schedule = False

  for m in HOUR_SLOT_RE.finditer(clean):
    sh, sm, eh, em = map(int, m.groups()[:4])
    ctx = m.group(0).lower()
    if any(k in ctx for k in ("відключ", "вимкн", "немає", "отключ", "выкл")):
      has_explicit_schedule = True
      if not any(k in ctx for k in ("без відключ", "можлив", "сіра", "может")):
        for h in time_range_to_hours(sh, sm, eh, em):
          off_hours.add(h)
    elif any(k in ctx for k in ("без відключ", "світло є", "ввімкн", "норма")):
      has_explicit_schedule = True

  if has_explicit_schedule:
    return True, sorted(off_hours)

  if NO_OUTAGE_RE.search(clean):
    return True, []

  return False, []


def extract_intervals_and_no_outage(clean_text):
  """
  Возвращает:
    found_hours: dict[q] -> set(hours)
    explicit_no_outage: dict[q] -> int
  """
  found_hours = defaultdict(set)
  explicit_no_outage = defaultdict(int)
  is_fresh_update = bool(UPDATE_HEADER_RE.search(clean_text))

  for line in clean_text.splitlines():
    line_s = line.strip()
    if not line_s:
      continue
    if re.search(r"черг[аи]\s+без\s+відключ", line_s, re.I):
      for q in re.findall(r"[1-6]\.[12]", line_s):
        explicit_no_outage[q] += 3 if is_fresh_update else 2

  for line in clean_text.splitlines():
    line_s = line.strip()
    if not line_s:
      continue
    if re.match(r"^(?:черги\s+з\s+відключ|зміни\s+для\s+черг|оновлено\s+графік)", line_s, re.I):
      continue

    q_match = QUEUE_LIST_RE.search(line_s)
    if not q_match:
      continue
    q_list = re.findall(r"[1-6]\.[12]", q_match.group(1))
    if not q_list:
      continue
    tail = re.sub(r"\(\s*\d+(?:[\.,]\d+)?\s*год\w*\s*\)", " ", line_s[q_match.end() :], flags=re.I)
    times_in_line = list(TIME_RANGE_RE.finditer(tail))
    if times_in_line:
      for tm in times_in_line:
        sh, sm, eh, em = map(int, tm.groups())
        ctx = tail[max(0, tm.start() - 25) : min(len(tail), tm.end() + 25)].lower()
        if "без відключ" in ctx:
          continue
        for h in time_range_to_hours(sh, sm, eh, em):
          for q in q_list:
            found_hours[q].add(h)
    elif NO_OUTAGE_RE.search(tail):
      for q in q_list:
        explicit_no_outage[q] += 3 if is_fresh_update else 2

  if not found_hours and not explicit_no_outage:
    flat_text = re.sub(r"\s+", " ", clean_text)
    for match in QUEUE_LIST_RE.finditer(flat_text):
      q_list = re.findall(r"[1-6]\.[12]", match.group(1))
      if not q_list:
        continue
      window = flat_text[match.end() : match.end() + 220]
      next_q = QUEUE_LIST_RE.search(window)
      if next_q:
        window = window[: next_q.start()]

      t_matches = list(TIME_RANGE_RE.finditer(window))
      if t_matches:
        for t_match in t_matches:
          sh, sm, eh, em = map(int, t_match.groups())
          for h in time_range_to_hours(sh, sm, eh, em):
            for q in q_list:
              found_hours[q].add(h)
      elif NO_OUTAGE_RE.search(window):
        for q in q_list:
          explicit_no_outage[q] += 2

  return found_hours, explicit_no_outage


def process_water_tg_source(src, notices_bucket, source_reports, warnings, now_dt=None):
  if now_dt is None:
    now_dt = get_kyiv_now()
  name = src["name"]
  url = src["url"]
  try:
    raw_html = fetch_url_text(url, referer="https://t.me/", timeout=15, retries=2)
    entries = extract_tg_entries(raw_html)
    before_cnt = len(notices_bucket)
    for e in entries[-15:]:
      collect_notice_from_entry(e, "Інфоксводоканал", notices_bucket, now_dt, default_category="water")
    added = len(notices_bucket) - before_cnt
    source_reports[name] = f"ok (water_notices: {added})"
    log_msg("INFO", f"[WATER] {name}: ok, water_notices={added}")
  except Exception as e:
    err_detail = f"err: {type(e).__name__}"
    source_reports[name] = err_detail
    msg = f"{name}: {err_detail} ({e})"
    warnings.append(msg)
    log_msg("WARN", f"[WATER] {msg}")


def process_tg_source(src, votes, no_outage_votes, latest_updates, source_reports, samples, warnings, tag, notices_bucket=None, emergency_state=None, now_dt=None):
  if now_dt is None:
    now_dt = get_kyiv_now()
  name = src["name"]
  url = src["url"]
  try:
    raw_html = fetch_url_text(url, referer="https://t.me/", timeout=15, retries=2)
    entries = extract_tg_entries(raw_html)

    if notices_bucket is not None:
      pretty_src = name.replace("backup_tg_", "").replace("tg_", "")
      for e in entries[-25:]:
        collect_notice_from_entry(e, pretty_src, notices_bucket, now_dt)

    if isinstance(emergency_state, dict):
      updated_em = evaluate_emergency_status(entries, now_dt, emergency_state)
      emergency_state.clear()
      emergency_state.update(updated_em)

    today_entries = [e for e in entries if is_post_for_today(e["text"], now_dt, post_dt=e.get("dt"))]
    light_entries = [e for e in today_entries if LIGHT_RE.search(e["text"])]
    if not light_entries:
      light_entries = [e for e in today_entries if e["images"]][-2:]
    else:
      light_entries = light_entries[-3:]

    parsed_hours = defaultdict(set)
    no_outage_q = defaultdict(int)
    text_snippets = []
    max_weight = 1
    newest_ts = 0.0

    for e in light_entries:
      e_dt = e.get("dt")
      if e_dt is not None:
        newest_ts = max(newest_ts, e_dt.timestamp())

      e_text = e["text"]
      if e_text:
        text_snippets.append(e_text)

      e_hours, e_no_out = extract_intervals_and_no_outage(e_text)
      has_text_schedule = bool(e_hours or e_no_out)

      if not has_text_schedule and e["images"]:
        for img_url in e["images"][:2]:
          try:
            img_bytes = fetch_image_bytes(img_url)
            g_hrs, g_no_out = parse_image_with_gemini(img_bytes, post_text=e_text, now_dt=now_dt)
            if g_hrs is not None:
              for q, hrs in g_hrs.items():
                e_hours[q].update(hrs)
              for q, w in (g_no_out or {}).items():
                e_no_out[q] += w
            else:
              ocr_txt = run_tesseract(img_bytes)
              if ocr_txt:
                text_snippets.append(ocr_txt)
                ocr_h, ocr_no = extract_intervals_and_no_outage(ocr_txt)
                for q, hrs in ocr_h.items():
                  e_hours[q].update(hrs)
                for q, w in ocr_no.items():
                  e_no_out[q] += w
          except Exception as img_err:
            log_msg("WARN", f"{name} image error: {type(img_err).__name__}")
            continue

      is_backup = str(tag).upper() == "BACKUP"
      is_urgent = bool(UPDATE_HEADER_RE.search(e_text)) and not is_backup
      if is_urgent:
        max_weight = max(max_weight, 3)

      for q, hrs in e_hours.items():
        if hrs:
          parsed_hours[q].update(hrs)
          if is_urgent and e_dt is not None:
            prev_upd = latest_updates.get(q)
            if prev_upd is None or e_dt.timestamp() >= prev_upd["ts"]:
              latest_updates[q] = {"ts": e_dt.timestamp(), "hours": set(hrs), "source": name}

      for q, w in e_no_out.items():
        no_outage_q[q] = max(no_outage_q[q], w)

    target_text = "\n".join(text_snippets)
    if name in ("tg_Sila_GO", "tg_xydessa") and target_text:
      samples[name] = target_text[:500]

    matched_q_count = sum(1 for v in parsed_hours.values() if v) + len(no_outage_q)
    source_reports[name] = (
        f"ok (queues_found: {matched_q_count}, no_outage: {len(no_outage_q)}, weight: {max_weight})"
    )
    log_msg(
        "INFO",
        f"[{tag}] {name}: ok, queues_found={matched_q_count}, weight={max_weight}, no_outage={dict(no_outage_q)}",
    )

    if matched_q_count == 0:
      msg = f"{name}: источник ответил, но очереди/интервалы не распознаны"
      warnings.append(msg)
      log_msg("WARN", msg)

    for q, hrs in parsed_hours.items():
      for h in hrs:
        votes[q][h] += max_weight
    for q, weight in no_outage_q.items():
      no_outage_votes[q] += weight

    return matched_q_count
  except Exception as e:
    err_detail = f"err: {type(e).__name__}"
    source_reports[name] = err_detail
    msg = f"{name}: {err_detail} ({e})"
    warnings.append(msg)
    log_msg("ERROR", f"[{tag}] {msg}")
    return 0


def collect_alerts_energy_queues(votes, no_outage_votes, source_reports, warnings):
  today_ok_count = 0
  tomorrow_queues = {q: [] for q in ALL_QUEUES}
  tomorrow_any = False
  consecutive_errors = 0

  for q in ALL_QUEUES:
    if consecutive_errors >= 2:
      warnings.append("alerts_energy: остановлен после повторных разрывов соединения")
      break

    q_url = f"{ALERTS_BASE}/{q}"
    try:
      raw_html = fetch_url_text(q_url, referer=ALERTS_BASE, timeout=12, retries=2, retry_delay=1.5)
      ok, hrs = parse_alerts_queue_page(raw_html)
      consecutive_errors = 0
      if ok:
        today_ok_count += 1
        if len(hrs) == 0:
          no_outage_votes[q] += 2
        else:
          for h in hrs:
            votes[q][h] += 2
      time.sleep(0.9)

      zavtra_url = f"{ALERTS_BASE}/{q}/zavtra"
      try:
        z_html = fetch_url_text(zavtra_url, referer=q_url, timeout=10, retries=1)
        z_ok, z_hrs = parse_alerts_queue_page(z_html)
        if z_ok and len(z_hrs) > 0:
          tomorrow_any = True
          tomorrow_queues[q] = z_hrs
      except Exception:
        pass
      time.sleep(0.6)
    except Exception as e:
      consecutive_errors += 1
      warnings.append(f"alerts_{q}: err {type(e).__name__}")
      time.sleep(1.2)

  source_reports["alerts_energy_queues"] = f"ok ({today_ok_count}/{len(ALL_QUEUES)} queues)"
  log_msg("INFO", f"[ALERTS] parsed {today_ok_count}/{len(ALL_QUEUES)} queues, tomorrow={tomorrow_any}")
  return tomorrow_queues if tomorrow_any else {}


def load_existing_schedule(path="schedule.json"):
  """Читает существующий schedule.json для защиты от пустой перезаписи при сбое источников."""
  if not os.path.exists(path):
    return {}
  try:
    with open(path, "r", encoding="utf-8") as f:
      data = json.load(f)
    return data if isinstance(data, dict) else {}
  except Exception:
    return {}


def load_previous_same_day_queues(today_prefix, existing_data=None):
  """Читает часы отключения из старого schedule.json, если он за сегодняшнюю дату."""
  prev = existing_data if isinstance(existing_data, dict) else load_existing_schedule()
  if not prev:
    return {}
  try:
    prev_updated = str(prev.get("updated_at", ""))
    if not prev_updated.startswith(today_prefix):
      return {}
    prev_queues = prev.get("queues")
    return prev_queues if isinstance(prev_queues, dict) else {}
  except Exception:
    return {}


def run_consensus_parser():
  now_dt = get_kyiv_now()
  now_str = now_dt.strftime("%Y-%m-%d %H:%M:%S")
  today_prefix = now_dt.strftime("%Y-%m-%d")
  cur_hour = now_dt.hour

  existing_data = load_existing_schedule()
  prev_queues = load_previous_same_day_queues(today_prefix, existing_data=existing_data)

  votes = {q: defaultdict(int) for q in ALL_QUEUES}
  no_outage_votes = defaultdict(int)
  latest_updates = {}
  source_reports = {}
  samples = {}
  warnings = []
  notices_bucket = []
  emergency_state = {"active": False, "ts": 0.0, "text": "", "time": "", "source": ""}
  total_matched = 0

  tomorrow_queues = collect_alerts_energy_queues(votes, no_outage_votes, source_reports, warnings)

  for src in TG_SOURCES:
    total_matched += process_tg_source(
        src,
        votes,
        no_outage_votes,
        latest_updates,
        source_reports,
        samples,
        warnings,
        tag="PRIMARY",
        notices_bucket=notices_bucket,
        emergency_state=emergency_state,
        now_dt=now_dt,
    )

  for wsrc in WATER_TG_SOURCES:
    process_water_tg_source(wsrc, notices_bucket, source_reports, warnings, now_dt=now_dt)

  recognized_queues_count = sum(
      1 for q in ALL_QUEUES if len(votes[q]) > 0 or no_outage_votes[q] > 0
  )

  if total_matched == 0 or recognized_queues_count < 6:
    log_msg(
        "WARN",
        f"Основные источники покрыли только {recognized_queues_count}/12 очередей — подключаем резервные Telegram-каналы",
    )
    for bsrc in BACKUP_TG_SOURCES:
      total_matched += process_tg_source(
          bsrc,
          votes,
          no_outage_votes,
          latest_updates,
          source_reports,
          samples,
          warnings,
          tag="BACKUP",
          notices_bucket=notices_bucket,
          emergency_state=emergency_state,
          now_dt=now_dt,
      )

  confirmed_queues = {}
  single_queues = {}
  no_outage_confirmed = []

  for q in ALL_QUEUES:
    confirmed = sorted([h for h, cnt in votes[q].items() if cnt >= 2])
    single = sorted([h for h, cnt in votes[q].items() if cnt == 1])

    if no_outage_votes[q] >= 3:
      confirmed_queues[q] = []
      no_outage_confirmed.append(q)
    elif no_outage_votes[q] >= 2 and not confirmed:
      confirmed_queues[q] = []
      no_outage_confirmed.append(q)
    elif q in latest_updates and latest_updates[q]["hours"]:
      merged = set(latest_updates[q]["hours"])
      prev_hrs = prev_queues.get(q)
      if isinstance(prev_hrs, list):
        for ph in prev_hrs:
          if isinstance(ph, int) and 0 <= ph < cur_hour:
            merged.add(ph)
      confirmed_queues[q] = sorted(merged)
    else:
      merged = set(confirmed if confirmed else single)
      prev_hrs = prev_queues.get(q)
      if isinstance(prev_hrs, list):
        for ph in prev_hrs:
          if isinstance(ph, int) and 0 <= ph < cur_hour:
            merged.add(ph)
      if not merged and isinstance(prev_hrs, list):
        merged.update(h for h in prev_hrs if isinstance(h, int) and 0 <= h < 24)
      confirmed_queues[q] = sorted(merged)

    single_queues[q] = single

  existing_queues = existing_data.get("queues") if isinstance(existing_data.get("queues"), dict) else {}
  has_existing_non_empty = any(
      isinstance(existing_queues.get(q), list) and len(existing_queues.get(q)) > 0
      for q in ALL_QUEUES
  )
  all_computed_empty = all(len(confirmed_queues.get(q, [])) == 0 for q in ALL_QUEUES)

  if total_matched == 0 and all_computed_empty and has_existing_non_empty:
    guard_msg = "Предохранитель: источники не вернули расписания, сохранён предыдущий непустой schedule.json"
    warnings.append(guard_msg)
    log_msg("WARN", guard_msg)
    for q in ALL_QUEUES:
      ex_hrs = existing_queues.get(q, [])
      if isinstance(ex_hrs, list):
        confirmed_queues[q] = sorted(
            {h for h in ex_hrs if isinstance(h, int) and 0 <= h < 24}
        )
    if isinstance(existing_data.get("no_outage_queues"), list):
      no_outage_confirmed = existing_data["no_outage_queues"]

  if not tomorrow_queues and isinstance(existing_data.get("tomorrow_queues"), dict):
    tomorrow_queues = existing_data["tomorrow_queues"]

  final_notices = deduplicate_notices(notices_bucket, limit=10)
  if not final_notices and isinstance(existing_data.get("notices"), list):
    prev_upd = str(existing_data.get("updated_at", ""))
    if prev_upd.startswith(today_prefix):
      filtered_prev = [
          n for n in existing_data["notices"]
          if isinstance(n, dict) and not is_notice_text_outdated(f"{n.get('title', '')}\n{n.get('text', '')}", now_dt)
      ]
      final_notices = filtered_prev[:10]

  active_sources = sum(1 for v in source_reports.values() if v.startswith("ok"))
  failed_sources = [k for k, v in source_reports.items() if not v.startswith("ok")]

  result = {
      "updated_at": now_str,
      "updated_hour": cur_hour,
      "region": "Odesa",
      "status": f"consensus_{active_sources}_of_{len(source_reports)}_sources",
      "emergency": {
          "active": bool(emergency_state.get("active")),
          "text": emergency_state.get("text", ""),
          "time": emergency_state.get("time", ""),
      },
      "no_outage_queues": no_outage_confirmed,
      "failed_sources": failed_sources,
      "warnings": warnings,
      "sources": source_reports,
      "samples": samples,
      "queues": confirmed_queues,
      "single_source_hints": single_queues,
      "notices": final_notices,
  }
  if tomorrow_queues:
    result["tomorrow_queues"] = tomorrow_queues

  with open("schedule.json", "w", encoding="utf-8") as f:
    json.dump(result, f, ensure_ascii=False, indent=2)
  log_msg("INFO", f"Saved schedule.json at {now_str}, active_sources={active_sources}, notices={len(final_notices)}, emergency={result['emergency']['active']}")


if __name__ == "__main__":
  run_consensus_parser()
