from collections import defaultdict
from concurrent.futures import ThreadPoolExecutor, as_completed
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
    {"name": "backup_tg_xydessa_live", "url": "https://t.me/s/xydessa_live"},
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

AD_BLOCK_PATTERNS = (
    "googlesyndication",
    "doubleclick",
    "adservice",
    "googletagmanager",
    "google-analytics",
    "facebook.net",
    "yandex",
    "hotjar",
    "clarity.ms",
    "taboola",
    "outbrain",
    "mgid",
    "propellerads",
    "adsterra",
)

LIGHT_RE = re.compile(
    r"(світл|свет|дтек|дтэк|черг|очеред|відключ|отключ|графік|график|gpv|оновлен|зміни)",
    re.I,
)

UPDATE_HEADER_RE = re.compile(
    r"(оновлен\w*\s+графік|зміни\s+для\s+черг|актуал\w*\s+графік|обновлен\w*\s+графік|новий\w*\s+графік|экстрен|екстре)",
    re.I,
)

EMERGENCY_ON_RE = re.compile(
    r"(?:екстрені\s+відключення|экстренные\s+отключения|аварійні\s+відключення|аварийные\s+отключения|графіки\s+не\s+діють|графики\s+не\s+действуют|введено\s+екстрені|введены\s+экстренные)",
    re.I,
)

EMERGENCY_OFF_RE = re.compile(
    r"(?:екстрені\s+відключення\s+скасовано|экстренные\s+отключения\s+отменены|повертаємося\s+до\s+графік|возвращаемся\s+к\s+график|скасовано\s+екстрені|отменены\s+экстреренные)",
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
    r"(?:на\s+завтра|на\s+завтро|завтра\s*,|\bзавтра\b)",
    re.I,
)

SCHEDULE_POST_FILTER_RE = re.compile(
    r"(?:графік\w*\s+(?:відключ\w*|стабілізаційн\w*|погодинн\w*|світл\w*)|график\w*\s+(?:отключен\w*|стабилизационн\w*|почасов\w*|свет\w*)|оприлюднен\w*\s+графік\w*|опубликован\w*\s+график\w*|обновлени\w*\s+графиков|оновленн\w*\s+графіків|черги\s+з\s+відключеннями|очереди\s+с\s+отключениями|gpv)",
    re.I,
)

DATE_IN_POST_RE = re.compile(r"\b(\d{1,2})[\./](\d{1,2})(?:[\./](20\d{2}))?\b")

REPAIR_WORK_RE = re.compile(
    r"(?:ремонт\w*\s+роб\w*|ремонтн\w*\s+работ\w*|ремонт\w*\s+(?:мереж|ліні\w*|лини\w*|водопровод\w*|газопровод\w*|труб\w*|обладнанн\w*|оборудован\w*|підстанц\w*|подстанц\w*|тепломереж\w*|теплосет\w*)|планов\w*\s+роб\w*|планов\w*\s+відключ\w*|планов\w*\s+отключ\w*|аварійн\w*\s+роб\w*|аварийн\w*\s+работ\w*|аварійн\w*\s+відключ\w*|аварийн\w*\s+отключ\w*|перекри\w*|призупинен\w*\s+(?:водопостачан\w*|газопостачан\w*|електропостачан\w*)|приостанов\w*\s+(?:водоснабжен\w*|газоснабжен\w*|электроснабжен\w*))",
    re.I,
)

STREET_OR_DISTRICT_RE = re.compile(
    r"(?:приморськ\w*|київськ\w*|киевск\w*|пересипськ\w*|пересыпск\w*|хаджибейськ\w*|хаджибейск\w*|одеськ\w*\s+район\w*|одесс\w*\s+район\w*|вул\.?|вулиц\w*|ул\.?|улиц\w*|пров\.?|провулок|пер\.?|переул\w*|просп\.?|проспект\w*|бул\.?|бульвар\w*|мікрорайон\w*|микрорайон\w*|ж/м|жилмассив\w*)",
    re.I,
)

POWER_NOTICE_RE = re.compile(
    r"(?:ремонт\w*\s+роб\w*|ремонтн\w*\s+работ\w*|планов\w*\s+ремонт\w*|аварійн\w*\s+відключ\w*|аварийн\w*\s+отключ\w*|екстрені\s+відключ\w*|экстренные\s+отключ\w*|без\s+(?:світла|света|електроенергії|электроэнергии)\s+(?:залишаться|останутся|будуть|будут))",
    re.I,
)

WATER_NOTICE_RE = re.compile(
    r"(?:інфоксводоканал|инфоксводоканал|водоканал\w*|водопостачан\w*|водоснабжен\w*|водопровод\w*|відключ\w*\s+вод\w*|отключ\w*\s+вод\w*|без\s+вод\w*|подач\w*\s+вод\w*|віднов\w*\s+вод\w*|відновил\w*\s+водопостачан\w*|з'?явил\w*\s+вод\w*|появил\w*\s+вод\w*|дали\s+вод\w*|вод\w*\s+(?:є|есть|пішла|пошла)|водічк\w*|водичк\w*)",
    re.I,
)

GAS_NOTICE_RE = re.compile(
    r"(?:одесагаз|одессагаз|газопостачан\w*|газоснабжен\w*|газопровод\w*|газорозподіл\w*|газораспределен\w*|відключ\w*\s+газ\w*|отключ\w*\s+газ\w*|без\s+газ\w*|подач\w*\s+газ\w*)",
    re.I,
)

PROMO_LINE_RE = re.compile(
    r"(?:підписатис\w*|подписаться|присоединиться|дивитись\s+графіки|смотреть\s+графики|t\.me/|https?://|@[\w_]{4,}|надіслати\s+новину|прислать\s+новость|реклама|зарядн\w*\s+станц\w*|зарядн\w*\s+станци\w*|переплачуват\w*|переплачиват\w*|промокод|знижк\w*|скидк\w*)",
    re.I,
)

NOISE_HASHTAGS_RE = re.compile(
    r"(?:#(?:реклама|важливо|важно|одеса|одесса|новини|новости|терміново|срочно|актуально|інфо|инфо))\b",
    re.I,
)

RU_MONTHS_MAP = {
    "янв": 1, "января": 1, "январь": 1,
    "фев": 2, "февраля": 2, "февраль": 2,
    "мар": 3, "марта": 3, "март": 3,
    "апр": 4, "апреля": 4, "апрель": 4,
    "май": 5, "мая": 5, "май": 5,
    "июн": 6, "июня": 6, "июнь": 6,
    "июл": 7, "июля": 7, "июль": 7,
    "авг": 8, "августа": 8, "август": 8,
    "сен": 9, "сентября": 9, "сентябрь": 9,
    "окт": 10, "октября": 10, "октябрь": 10,
    "ноя": 11, "ноября": 11, "ноябрь": 11,
    "дек": 12, "декабря": 12, "декабрь": 12,
}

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
    **RU_MONTHS_MAP,
}

UA_DATE_SPAN_RE = re.compile(
    r"\b(\d{1,2})(?:\s*[-–—]\s*(\d{1,2}))?\s+(січ\w*|лют\w*|бер\w*|квіт\w*|трав\w*|черв\w*|лип\w*|серп\w*|вер\w*|жовт\w*|лист\w*|груд\w*|янв\w*|фев\w*|мар\w*|апр\w*|май\w*|мая\w*|июн\w*|июл\w*|авг\w*|сен\w*|окт\w*|ноя\w*|дек\w*)(?:\s+(20\d{2}))?",
    re.I,
)


def normalize_hashtags_for_matching(text):
  """Убирает # и заменяет _ на пробелы для поиска слов, чтобы хэштеги не мешали матчам."""
  if not text:
    return ""
  s = re.sub(r"#", " ", text)
  s = re.sub(r"_+", " ", s)
  return re.sub(r"\s+", " ", s).strip()


def log_msg(level, message):
  print(f"[{level}] {message}")


def get_kyiv_now():
  return datetime.now(timezone(timedelta(hours=2)))


def is_post_for_today(text, now_dt, post_dt=None):
  """Проверяет, относится ли пост именно к сегодняшнему дню (а не к завтрашнему)."""
  if post_dt is not None:
    age_hours = (now_dt - post_dt).total_seconds() / 3600.0
    if age_hours > 20 or post_dt.date() < now_dt.date():
      return False

  if not text:
    return post_dt is not None and post_dt.date() == now_dt.date()

  head = "\n".join(text.splitlines()[:8])
  norm_head = normalize_hashtags_for_matching(head)
  if TOMORROW_HEADER_RE.search(norm_head):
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

  for m in UA_DATE_SPAN_RE.finditer(norm_head):
    d1 = int(m.group(1))
    d2 = int(m.group(2)) if m.group(2) else d1
    mon_raw = (m.group(3) or "").lower()
    month_num = None
    for prefix, m_idx in UA_MONTHS_MAP.items():
      if mon_raw.startswith(prefix):
        month_num = m_idx
        break
    if month_num:
      days_set = set(range(min(d1, d2), max(d1, d2) + 1))
      if month_num == today_m and today_d not in days_set:
        return False

  return True


def extract_tomorrow_queues_from_entries(entries, now_dt):
  """Извлекает расписание на завтра из свежих постов, явно помеченных на завтра."""
  tomorrow_dt = now_dt.date() + timedelta(days=1)
  tom_d, tom_m = tomorrow_dt.day, tomorrow_dt.month
  tom_hours = defaultdict(set)

  for e in entries[-15:]:
    post_dt = e.get("dt")
    txt = e.get("text") or ""
    if not txt or post_dt is None:
      continue
    if (now_dt - post_dt).total_seconds() / 3600.0 > 24:
      continue
    norm_txt = normalize_hashtags_for_matching(txt)
    head_norm = "\n".join(norm_txt.splitlines()[:6])
    has_tom_word = bool(TOMORROW_HEADER_RE.search(head_norm))
    has_tom_date = False
    for d_str, m_str, _ in DATE_IN_POST_RE.findall(head_norm):
      if int(d_str) == tom_d and int(m_str) == tom_m:
        has_tom_date = True
    for m in UA_DATE_SPAN_RE.finditer(head_norm):
      d1 = int(m.group(1))
      d2 = int(m.group(2)) if m.group(2) else d1
      mon_raw = (m.group(3) or "").lower()
      for prefix, m_idx in UA_MONTHS_MAP.items():
        if mon_raw.startswith(prefix) and m_idx == tom_m:
          if tom_d in range(min(d1, d2), max(d1, d2) + 1):
            has_tom_date = True
    if not (has_tom_word or has_tom_date):
      continue

    hrs_map, _ = extract_intervals_and_no_outage(norm_txt)
    for q, hrs in hrs_map.items():
      if hrs:
        tom_hours[q].update(hrs)

  return {q: sorted(tom_hours[q]) for q in ALL_QUEUES if tom_hours.get(q)}


def is_notice_text_outdated(text, now_dt):
  if not text or now_dt is None:
    return False
  norm_txt = normalize_hashtags_for_matching(text)
  today_date = now_dt.date()
  cur_year = now_dt.year
  extracted_dates = []

  for m in UA_DATE_SPAN_RE.finditer(norm_txt):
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

  for m in DATE_IN_POST_RE.finditer(norm_txt):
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
  if not raw_text:
    return ""
  kept_lines = []
  for line in raw_text.splitlines():
    s = line.strip()
    if not s or PROMO_LINE_RE.search(normalize_hashtags_for_matching(s)):
      continue
    s = NOISE_HASHTAGS_RE.sub(" ", s)
    s = re.sub(r"^[➡️👉🔹🔸⚡💧🔥💡📢❗⚠️•\-–—]+\s*", "", s).strip()
    s = re.sub(r"[ \t]+", " ", s).strip()
    if len(s) >= 3:
      kept_lines.append(s)
  return "\n".join(kept_lines).strip()[:4000]


def classify_notice(text, default_category=None):
  """Отбирает адресные ремонты/аварии/наличие воды, газа и света, отсекая общие сводки графиков и рекламу."""
  if not text or len(text) < 20:
    return None
  norm_txt = normalize_hashtags_for_matching(text)
  if PROMO_LINE_RE.search(norm_txt):
    return None

  if default_category == "water":
    return (
        "water"
        if re.search(
            r"(?:вод|водічк|водичк|водоканал|водопостач|водоснабж|адрес|вул|ул|пров|пер|відключ|отключ|ремонт|робіт|работ|є|есть|дали|з'?явил|появил)",
            norm_txt,
            re.I,
        )
        else None
    )

  if WATER_NOTICE_RE.search(norm_txt) or (
      REPAIR_WORK_RE.search(norm_txt)
      and re.search(r"(?:вод|водічк|водичк|водоканал|водопостач|водоснабж|водопровод)", norm_txt, re.I)
  ):
    return "water"

  if GAS_NOTICE_RE.search(norm_txt) or (
      REPAIR_WORK_RE.search(norm_txt)
      and re.search(r"(?:газ|газопостач|газоснабж|газопровод)", norm_txt, re.I)
  ):
    return "gas"

  if SCHEDULE_POST_FILTER_RE.search(norm_txt) or TOMORROW_HEADER_RE.search(norm_txt):
    return None

  queues_mentioned = len(set(re.findall(r"\b[1-6]\.[12]\b", norm_txt)))
  if queues_mentioned >= 2:
    return None

  has_repair_or_emergency = bool(POWER_NOTICE_RE.search(norm_txt) or REPAIR_WORK_RE.search(norm_txt))
  has_light_context = bool(re.search(r"(?:світл|свет|електро|электро|дтек|дтэк|укренерго|укрэнерго)", norm_txt, re.I))
  has_address_or_emergency = bool(
      STREET_OR_DISTRICT_RE.search(norm_txt)
      or re.search(r"(?:екстрені|экстренные|аварійн|аварийн|ремонт)", norm_txt, re.I)
  )

  if has_repair_or_emergency and has_light_context and has_address_or_emergency:
    return "power"

  return None


def collect_notice_from_entry(entry, source_label, notices_bucket, now_dt, default_category=None):
  post_dt = entry.get("dt")
  if post_dt is not None:
    age_hours = (now_dt - post_dt).total_seconds() / 3600.0
    if age_hours > 36 or age_hours < -2:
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
    title = (
        combined_head
        if len(combined_head) <= 115
        else (combined_head[:115].rsplit(" ", 1)[0].strip() or combined_head[:115].strip()) + "..."
    )
  else:
    sentence_m = re.match(r"^(.{12,115}?[.!?])(?:\s|$)", first_line)
    if sentence_m:
      title = sentence_m.group(1).strip()
    elif len(first_line) > 115:
      title = (first_line[:115].rsplit(" ", 1)[0].strip() or first_line[:115].strip()) + "..."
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


def deduplicate_notices(notices_list, limit=15):
  sorted_items = sorted(notices_list, key=lambda x: x.get("_ts", 0), reverse=True)
  seen_keys = set()
  unique = []
  for item in sorted_items:
    if classify_notice(item.get("text", ""), default_category="water" if item.get("category") == "water" else None) is None:
      continue
    norm_key = re.sub(r"\W+", "", normalize_hashtags_for_matching(item["text"]).lower())[:90]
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
  best = dict(current_best) if isinstance(current_best, dict) else {"active": False, "ts": 0.0, "text": "", "time": "", "source": ""}
  for e in entries[-25:]:
    post_dt = e.get("dt")
    txt = e.get("text") or ""
    if not txt or post_dt is None:
      continue
    age_hours = (now_dt - post_dt).total_seconds() / 3600.0
    if age_hours > 5.5 or age_hours < -1:
      continue
    norm_txt = normalize_hashtags_for_matching(txt)
    if not re.search(r"(?:одес|област|дтек|укренерго|світл|свет)", norm_txt, re.I):
      continue
    ts_val = post_dt.timestamp()
    if ts_val < best.get("ts", 0.0):
      continue
    if EMERGENCY_OFF_RE.search(norm_txt):
      best = {"active": False, "ts": ts_val, "text": "", "time": post_dt.strftime("%H:%M"), "source": ""}
    elif EMERGENCY_ON_RE.search(norm_txt):
      cleaned = clean_notice_text(txt)
      first_line = (cleaned.splitlines()[0] if cleaned.splitlines() else "В Одеській області діють екстрені відключення").strip()
      if len(first_line) > 130:
        first_line = first_line[:127].rsplit(" ", 1)[0] + "..."
      best = {"active": True, "ts": ts_val, "text": first_line, "time": post_dt.strftime("%H:%M"), "source": "Telegram"}
  return best


def parse_image_with_gemini(img_bytes, post_text="", now_dt=None):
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
        "Определи для очередей 1.1, 1.2, 2.1, 2.2, 3.1, 3.2, 4.1, 4.2, 5.1, 5.2, 6.1, 6.2 "
        "часы гарантированного отключения света (целые числа 0..23). "
        'Отвечай СТРОГО JSON вида: {"queues": {"1.1": [6, 7]}, "no_outage": ["3.1"]}'
    )
    if post_text:
      prompt += f"\nТекст поста: {post_text[:400]}"
    payload = {
        "contents": [{"parts": [{"text": prompt}, {"inline_data": {"mime_type": "image/jpeg", "data": b64_img}}]}],
        "generationConfig": {"temperature": 0, "responseMimeType": "application/json"},
    }
    url = f"https://generativelanguage.googleapis.com/v1beta/models/gemini-2.5-flash:generateContent?key={api_key}"
    req = urllib.request.Request(url, data=json.dumps(payload).encode("utf-8"), headers={"Content-Type": "application/json"}, method="POST")
    with urllib.request.urlopen(req, timeout=18) as resp:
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


def fetch_url_text(url, referer=None, timeout=9, retries=2, retry_delay=0.5):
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
        time.sleep(retry_delay)
  raise last_err


def fetch_url_with_browser(url, timeout_ms=15000):
  """Заходит на страницу через headless Chromium с блокировкой рекламы и трекеров."""
  try:
    from playwright.sync_api import sync_playwright
  except ImportError:
    return None

  try:
    with sync_playwright() as p:
      browser = p.chromium.launch(
          headless=True,
          args=[
              "--no-sandbox",
              "--disable-dev-shm-usage",
              "--disable-blink-features=AutomationControlled",
          ],
      )
      context = browser.new_context(
          user_agent=(
              "Mozilla/5.0 (Windows NT 10.0; Win64; x64) "
              "AppleWebKit/537.36 (KHTML, like Gecko) "
              "Chrome/125.0.0.0 Safari/537.36"
          ),
          locale="uk-UA",
      )
      page = context.new_page()

      def handle_route(route):
        req_url = route.request.url.lower()
        res_type = route.request.resource_type
        if res_type in ("image", "media", "font") or any(pat in req_url for pat in AD_BLOCK_PATTERNS):
          route.abort()
        else:
          route.continue_()

      page.route("**/*", handle_route)
      page.set_default_timeout(timeout_ms)
      page.goto(url, wait_until="domcontentloaded")
      try:
        page.wait_for_load_state("networkidle", timeout=6000)
      except Exception:
        page.wait_for_timeout(1500)

      content = page.content()
      browser.close()
      return content
  except Exception as e:
    log_msg("WARN", f"Browser fallback error for {url}: {type(e).__name__}: {e}")
    return None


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
          timeout=18,
      )
      if proc.returncode == 0:
        return proc.stdout.strip()
    finally:
      if os.path.exists(tmp_path):
        os.remove(tmp_path)
  except Exception as e:
    log_msg("WARN", f"OCR error: {type(e).__name__}: {e}")
  return ""


def fetch_image_bytes(img_url):
  req = urllib.request.Request(
      img_url,
      headers={"User-Agent": "Mozilla/5.0 (Windows NT 10.0; Win64; x64)", "Referer": "https://t.me/"},
  )
  with urllib.request.urlopen(req, timeout=10) as resp:
    return resp.read()


def parse_tg_datetime(block):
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
  clean = normalize_hashtags_for_matching(html_to_clean_text(raw_html))
  off_hours = set()
  has_explicit_schedule = False

  for line in clean.splitlines():
    line_s = line.strip()
    if not line_s:
      continue
    low = line_s.lower()
    if any(k in low for k in ("можлив", "сіра", "серая", "может", "без відключ", "без отключ", "світло є", "свет есть", "ввімкн", "норма")):
      if any(m in low for m in ("без відключ", "світло є", "ввімкн", "норма", "можлив", "сіра")):
        has_explicit_schedule = True
      continue

    if any(k in low for k in ("гарантован", "відключення світла", "світла немає", "отключение света", "света нет", "вимкнення")):
      has_explicit_schedule = True
      for tm in TIME_RANGE_RE.finditer(line_s):
        sh, sm, eh, em = map(int, tm.groups())
        for h in time_range_to_hours(sh, sm, eh, em):
          off_hours.add(h)

  if has_explicit_schedule:
    return True, sorted(off_hours)
  if NO_OUTAGE_RE.search(clean):
    return True, []
  return False, []


def extract_intervals_and_no_outage(clean_text):
  found_hours = defaultdict(set)
  explicit_no_outage = defaultdict(int)
  norm_text = normalize_hashtags_for_matching(clean_text)
  is_fresh_update = bool(UPDATE_HEADER_RE.search(norm_text))

  for line in norm_text.splitlines():
    line_s = line.strip()
    if not line_s:
      continue
    if re.search(r"черг[аи]\s+без\s+відключ", line_s, re.I):
      for q in re.findall(r"[1-6]\.[12]", line_s):
        explicit_no_outage[q] += 3 if is_fresh_update else 2

  for line in norm_text.splitlines():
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
    flat_text = re.sub(r"\s+", " ", norm_text)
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


def fetch_tg_source_worker(src, tag, now_dt):
  """Выполняет сетевой запрос и разбор одного Telegram-источника в отдельном потоке."""
  name = src["name"]
  url = src["url"]
  local_notices = []
  local_emergency = {"active": False, "ts": 0.0, "text": "", "time": "", "source": ""}
  try:
    raw_html = fetch_url_text(url, referer="https://t.me/", timeout=9, retries=2, retry_delay=0.4)
    entries = extract_tg_entries(raw_html)

    pretty_src = name.replace("backup_tg_", "").replace("tg_", "")
    for e in entries[-25:]:
      collect_notice_from_entry(e, pretty_src, local_notices, now_dt)

    local_emergency = evaluate_emergency_status(entries, now_dt, local_emergency)
    local_tomorrow = extract_tomorrow_queues_from_entries(entries, now_dt)

    today_entries = [e for e in entries if is_post_for_today(e["text"], now_dt, post_dt=e.get("dt"))]
    light_entries = [e for e in today_entries if LIGHT_RE.search(normalize_hashtags_for_matching(e["text"]))]
    if not light_entries:
      light_entries = [e for e in today_entries if e["images"]][-1:]
    else:
      light_entries = light_entries[-2:]

    parsed_hours = defaultdict(set)
    no_outage_q = defaultdict(int)
    local_updates = {}
    text_snippets = []
    max_weight = 1

    for e in light_entries:
      e_dt = e.get("dt")
      e_text = e["text"]
      if e_text:
        text_snippets.append(e_text)

      e_hours, e_no_out = extract_intervals_and_no_outage(e_text)
      has_text_schedule = bool(e_hours or e_no_out)

      if not has_text_schedule and e["images"]:
        for img_url in e["images"][:1]:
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
          except Exception:
            continue

      is_backup = str(tag).upper() == "BACKUP"
      is_urgent = bool(UPDATE_HEADER_RE.search(normalize_hashtags_for_matching(e_text))) and not is_backup
      if is_urgent:
        max_weight = max(max_weight, 3)

      for q, hrs in e_hours.items():
        if hrs:
          parsed_hours[q].update(hrs)
          if is_urgent and e_dt is not None:
            prev_upd = local_updates.get(q)
            if prev_upd is None or e_dt.timestamp() >= prev_upd["ts"]:
              local_updates[q] = {"ts": e_dt.timestamp(), "hours": set(hrs), "source": name}

      for q, w in e_no_out.items():
        no_outage_q[q] = max(no_outage_q[q], w)

    matched_q_count = sum(1 for v in parsed_hours.values() if v) + len(no_outage_q)
    return {
        "ok": True,
        "name": name,
        "tag": tag,
        "parsed_hours": parsed_hours,
        "no_outage_q": no_outage_q,
        "local_updates": local_updates,
        "max_weight": max_weight,
        "matched_q_count": matched_q_count,
        "sample": "\n".join(text_snippets)[:500] if name in ("tg_Sila_GO", "tg_xydessa") and text_snippets else "",
        "notices": local_notices,
        "emergency": local_emergency,
        "tomorrow": local_tomorrow,
    }
  except Exception as e:
    return {
        "ok": False,
        "name": name,
        "tag": tag,
        "err": f"{type(e).__name__}: {e}",
        "err_short": f"err: {type(e).__name__}",
        "notices": local_notices,
        "emergency": local_emergency,
        "tomorrow": {},
    }


def fetch_water_worker(src, now_dt):
  name = src["name"]
  url = src["url"]
  bucket = []
  try:
    raw_html = fetch_url_text(url, referer="https://t.me/", timeout=9, retries=2, retry_delay=0.4)
    entries = extract_tg_entries(raw_html)
    for e in entries[-15:]:
      collect_notice_from_entry(e, "Інфоксводоканал", bucket, now_dt, default_category="water")
    return {"ok": True, "name": name, "notices": bucket}
  except Exception as e:
    return {"ok": False, "name": name, "err": f"{type(e).__name__}: {e}", "err_short": f"err: {type(e).__name__}", "notices": []}


def fetch_alerts_single_queue(q, check_tomorrow=False):
  q_url = f"{ALERTS_BASE}/{q}"
  ok = False
  hrs = []
  last_err = "no_schedule"

  try:
    raw_html = fetch_url_text(q_url, referer=ALERTS_BASE, timeout=8, retries=1)
    ok, hrs = parse_alerts_queue_page(raw_html)
  except Exception as e:
    last_err = type(e).__name__

  if not ok:
    browser_html = fetch_url_with_browser(q_url)
    if browser_html:
      ok, hrs = parse_alerts_queue_page(browser_html)
      if ok:
        last_err = ""

  if not ok:
    return {"ok": False, "q": q, "err": last_err}

  z_hrs = []
  if check_tomorrow:
    z_url = f"{q_url}/zavtra"
    z_ok = False
    z_parsed = []
    try:
      z_html = fetch_url_text(z_url, referer=q_url, timeout=7, retries=1)
      z_ok, z_parsed = parse_alerts_queue_page(z_html)
    except Exception:
      pass
    if not z_ok:
      z_browser = fetch_url_with_browser(z_url)
      if z_browser:
        z_ok, z_parsed = parse_alerts_queue_page(z_browser)
    if z_ok and z_parsed:
      z_hrs = z_parsed

  return {"ok": True, "q": q, "hrs": hrs, "z_hrs": z_hrs}


def collect_alerts_energy_fast(votes, no_outage_votes, source_reports, warnings, now_dt):
  """Опрос alerts.energy только для расписания на завтра (не вмешивается в сегодняшний график)."""
  check_tomorrow = now_dt.hour >= 17
  if not check_tomorrow:
    source_reports["alerts_energy_queues"] = "skip (tomorrow_only_after_17)"
    return {}

  today_ok_count = 0
  tomorrow_queues = {q: [] for q in ALL_QUEUES}
  tomorrow_any = False

  probe = fetch_alerts_single_queue("1.1", check_tomorrow=True)
  if not probe["ok"]:
    source_reports["alerts_energy_queues"] = f"skip ({probe.get('err', 'err')})"
    warnings.append(f"alerts_energy: пропущен ({probe.get('err', 'err')})")
    return {}

  results = [probe]
  with ThreadPoolExecutor(max_workers=3) as pool:
    futs = [pool.submit(fetch_alerts_single_queue, q, True) for q in ALL_QUEUES[1:]]
    for f in as_completed(futs):
      results.append(f.result())

  for res in results:
    q = res["q"]
    if res["ok"]:
      today_ok_count += 1
      if res["z_hrs"]:
        tomorrow_any = True
        tomorrow_queues[q] = res["z_hrs"]

  source_reports["alerts_energy_queues"] = f"ok ({today_ok_count}/{len(ALL_QUEUES)} queues)"
  return tomorrow_queues if tomorrow_any else {}


def load_existing_schedule(path="schedule.json"):
  if not os.path.exists(path):
    return {}
  try:
    with open(path, "r", encoding="utf-8") as f:
      data = json.load(f)
    return data if isinstance(data, dict) else {}
  except Exception:
    return {}


def load_previous_same_day_queues(today_prefix, existing_data=None):
  prev = existing_data if isinstance(existing_data, dict) else load_existing_schedule()
  if not prev:
    return {}
  try:
    if not str(prev.get("updated_at", "")).startswith(today_prefix):
      return {}
    prev_queues = prev.get("queues")
    return prev_queues if isinstance(prev_queues, dict) else {}
  except Exception:
    return {}


def apply_tg_worker_result(res, votes, no_outage_votes, latest_updates, source_reports, samples, warnings, notices_bucket, emergency_state, tomorrow_bucket):
  name = res["name"]
  notices_bucket.extend(res.get("notices") or [])

  tom_map = res.get("tomorrow") or {}
  for q, hrs in tom_map.items():
    if q in ALL_QUEUES and hrs:
      tomorrow_bucket[q].update(hrs)

  em = res.get("emergency") or {}
  if em.get("ts", 0.0) > emergency_state.get("ts", 0.0):
    emergency_state.clear()
    emergency_state.update(em)

  if not res["ok"]:
    source_reports[name] = res["err_short"]
    warnings.append(f"{name}: {res['err_short']} ({res['err']})")
    return 0

  matched_q_count = res["matched_q_count"]
  max_weight = res["max_weight"]
  no_outage_q = res["no_outage_q"]
  parsed_hours = res["parsed_hours"]

  if res["sample"]:
    samples[name] = res["sample"]

  source_reports[name] = f"ok (queues_found: {matched_q_count}, no_outage: {len(no_outage_q)}, weight: {max_weight})"
  if matched_q_count == 0:
    warnings.append(f"{name}: источник ответил, но очереди/интервалы не распознаны")

  for q, hrs in parsed_hours.items():
    for h in hrs:
      votes[q][h] += max_weight
  for q, w in no_outage_q.items():
    no_outage_votes[q] += w
  for q, upd in res["local_updates"].items():
    prev_upd = latest_updates.get(q)
    if prev_upd is None or upd["ts"] >= prev_upd["ts"]:
      latest_updates[q] = upd

  return matched_q_count


def run_consensus_parser():
  t0 = time.monotonic()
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
  tomorrow_bucket = defaultdict(set)
  emergency_state = {"active": False, "ts": 0.0, "text": "", "time": "", "source": ""}
  total_matched = 0

  with ThreadPoolExecutor(max_workers=5) as pool:
    tg_futs = [pool.submit(fetch_tg_source_worker, src, "PRIMARY", now_dt) for src in TG_SOURCES]
    water_futs = [pool.submit(fetch_water_worker, wsrc, now_dt) for wsrc in WATER_TG_SOURCES]

    for f in as_completed(tg_futs):
      total_matched += apply_tg_worker_result(
          f.result(), votes, no_outage_votes, latest_updates, source_reports, samples, warnings, notices_bucket, emergency_state, tomorrow_bucket
      )

    for f in as_completed(water_futs):
      wres = f.result()
      notices_bucket.extend(wres.get("notices") or [])
      if wres["ok"]:
        source_reports[wres["name"]] = f"ok (water_notices: {len(wres['notices'])})"
      else:
        source_reports[wres["name"]] = wres["err_short"]
        warnings.append(f"{wres['name']}: {wres['err_short']} ({wres['err']})")

  alerts_tomorrow = collect_alerts_energy_fast(votes, no_outage_votes, source_reports, warnings, now_dt)
  for q, hrs in alerts_tomorrow.items():
    if hrs:
      tomorrow_bucket[q].update(hrs)

  recognized_queues_count = sum(
      1 for q in ALL_QUEUES if len(votes[q]) > 0 or no_outage_votes[q] > 0
  )

  if total_matched == 0 or recognized_queues_count < 6:
    with ThreadPoolExecutor(max_workers=4) as pool:
      b_futs = [pool.submit(fetch_tg_source_worker, bsrc, "BACKUP", now_dt) for bsrc in BACKUP_TG_SOURCES]
      for f in as_completed(b_futs):
        total_matched += apply_tg_worker_result(
            f.result(), votes, no_outage_votes, latest_updates, source_reports, samples, warnings, notices_bucket, emergency_state, tomorrow_bucket
        )

  confirmed_queues = {}
  single_queues = {}
  no_outage_confirmed = []

  for q in ALL_QUEUES:
    confirmed = sorted([h for h, cnt in votes[q].items() if cnt >= 2])
    single = sorted([h for h, cnt in votes[q].items() if cnt == 1])
    prev_hrs = prev_queues.get(q)

    if no_outage_votes[q] >= 3 or (no_outage_votes[q] >= 2 and not confirmed):
      confirmed_queues[q] = []
      if not confirmed:
        no_outage_confirmed.append(q)
    elif q in latest_updates and latest_updates[q]["hours"]:
      confirmed_queues[q] = sorted(latest_updates[q]["hours"])
    elif confirmed:
      confirmed_queues[q] = confirmed
    elif single:
      confirmed_queues[q] = single
    elif isinstance(prev_hrs, list):
      confirmed_queues[q] = sorted({h for h in prev_hrs if isinstance(h, int) and 0 <= h < 24})
    else:
      confirmed_queues[q] = []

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
        confirmed_queues[q] = sorted({h for h in ex_hrs if isinstance(h, int) and 0 <= h < 24})
    if isinstance(existing_data.get("no_outage_queues"), list):
      no_outage_confirmed = existing_data["no_outage_queues"]

  tomorrow_queues = {q: sorted(tomorrow_bucket[q]) for q in ALL_QUEUES if tomorrow_bucket.get(q)}
  if not tomorrow_queues and isinstance(existing_data.get("tomorrow_queues"), dict):
    tomorrow_queues = existing_data["tomorrow_queues"]

  final_notices = deduplicate_notices(notices_bucket, limit=15)
  if not final_notices and isinstance(existing_data.get("notices"), list):
    prev_upd = str(existing_data.get("updated_at", ""))
    if prev_upd.startswith(today_prefix):
      filtered_prev = [
          n for n in existing_data["notices"]
          if isinstance(n, dict)
          and not is_notice_text_outdated(f"{n.get('title', '')}\n{n.get('text', '')}", now_dt)
          and classify_notice(n.get("text", ""), default_category="water" if n.get("category") == "water" else None) is not None
      ]
      final_notices = filtered_prev[:15]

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
  elapsed = time.monotonic() - t0
  log_msg("INFO", f"Saved schedule.json at {now_str} in {elapsed:.2f}s, active_sources={active_sources}, notices={len(final_notices)}")


if __name__ == "__main__":
  run_consensus_parser()
