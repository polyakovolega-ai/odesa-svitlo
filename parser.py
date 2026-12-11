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
    {"name": "backup_tg_svet_odessaa", "url": "https://t.me/s/svet_odessaa"},
    {"name": "backup_tg_odesa_svitlo_svet1", "url": "https://t.me/s/odesa_svitlo_svet1"},
    {"name": "backup_tg_dtek_odessa_info", "url": "https://t.me/s/dtek_odesa_info"},
    {"name": "backup_tg_odessa_svitlo", "url": "https://t.me/s/odessa_svitlo"},
]

NOTICES_TG_SOURCES = [
    {"name": "tg_infoxvodokanal", "url": "https://t.me/s/infoxvodokanal", "label": "Інфоксводоканал", "default_category": "water"},
    {"name": "tg_xydessa_live", "url": "https://t.me/s/xydessa_live", "label": "XYDESSA LIVE", "default_category": None},
    {"name": "tg_odesacityofficial", "url": "https://t.me/s/odesacityofficial", "label": "Одеса. Офіційно", "default_category": None},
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
    r"(?:ремонт\w*\s+роб\w*|ремонтн\w*\s+работ\w*|ремонт\w*\s+(?:мереж|сетей|ліні\w*|лини\w*|водопровод\w*|газопровод\w*|труб\w*|обладнанн\w*|оборудован\w*|підстанц\w*|подстанц\w*|тепломереж\w*|теплосет\w*)|планов\w*\s+роб\w*|планов\w*\s+відключ\w*|планов\w*\s+отключ\w*|аварійн\w*\s+роб\w*|аварийн\w*\s+работ\w*|аварійн\w*\s+відключ\w*|аварийн\w*\s+отключ\w*|перекри\w*|призупинен\w*\s+(?:водопостачан\w*|газопостачан\w*|електропостачан\w*)|приостанов\w*\s+(?:водоснабжен\w*|газоснабжен\w*|электроснабжен\w*))",
    re.I,
)

STREET_OR_DISTRICT_RE = re.compile(
    r"(?:приморськ\w*|приморск\w*|київськ\w*|киевск\w*|пересипськ\w*|пересыпск\w*|хаджибейськ\w*|хаджибейск\w*|одеськ\w*\s+район\w*|одесск\w*\s+район\w*|вул\.?|вулиц\w*|ул\.?|улиц\w*|пров\.?|провулок|пер\.?|переул\w*|просп\.?|проспект\w*|бул\.?|бульвар\w*|мікрорайон\w*|микрорайон\w*|ж/м|жилмассив\w*)",
    re.I,
)

POWER_NOTICE_RE = re.compile(
    r"(?:ремонт\w*\s+роб\w*|ремонтн\w*\s+работ\w*|ремонт\w*\s+(?:мереж|сетей)|планов\w*\s+ремонт\w*|аварійн\w*\s+відключ\w*|аварийн\w*\s+отключ\w*|екстрені\s+відключ\w*|экстренные\s+отключ\w*|без\s+(?:світла|света|електроенергії|электроэнергии)\s+(?:залишаться|останутся|будуть|будут)|света\s+не\s+будет|світла\s+не\s+буде)",
    re.I,
)

WATER_NOTICE_RE = re.compile(
    r"(?:інфоксводоканал|инфоксводоканал|водоканал\w*|водопостачан\w*|водоснабжен\w*|водопровод\w*|відключ\w*\s+вод\w*|отключ\w*\s+вод\w*|без\s+вод\w*|подач\w*\s+вод\w*|віднов\w*\s+вод\w*|відновил\w*\s+водопостачан\w*|з'?явил\w*\s+вод\w*|появил\w*\s+вод\w*|дали\s+вод\w*|вод\w*\s+(?:є|есть|пішла|пошла)|водічк\w*|водичк\w*)",
    re.I,
)

WATER_ACTION_OR_ADDR_RE = re.compile(
    r"(?:відключ\w*|отключ\w*|включ\w*|без\s+вод\w*|подач\w*\s+вод\w*|віднов\w*|водопостач\w*|водоснабж\w*|водопровод\w*|ремонт\w*|аварі\w*|авари\w*|з'?явил\w*\s+вод\w*|появил\w*\s+вод\w*|дали\s+вод\w*|вул\.?|ул\.?|пров\.?|пер\.?|ж/м|район\w*)",
    re.I,
)

GAS_NOTICE_RE = re.compile(
    r"(?:одесагаз|одессагаз|газопостачан\w*|газоснабжен\w*|газопровод\w*|газорозподіл\w*|газораспределен\w*|відключ\w*\s+газ\w*|отключ\w*\s+газ\w*|без\s+газ\w*|подач\w*\s+газ\w*)",
    re.I,
)

TRANSPORT_NOTICE_RE = re.compile(
    r"(?:тролейбус\w*|троллейбус\w*|трамва[йяюїє]\w*|маршрут\w*\s+(?:№|\d+|рух|движен|змін|измен|тимчас|времен|об'?їзд|объезд|скороч|сокращ|віднов|возобнов|зупин|останов|призупин|приостанов)|(?:рух|движен\w*)\s+(?:транспорт\w*|тролейбус\w*|троллейбус\w*|трамва\w*|автобус\w*|маршрут\w*)|перекрит\w*\s+(?:рух|движен|вул|ул|просп|пров|пер|дорог|проїзд|проезд)|перекрыт\w*\s+(?:движен|ул|просп|пер|дорог|проезд)|об'?їзд\w*|объезд\w*|одесміськелектротранс|одесгорэлектротранс|огэт|омет|електротранспорт\w*|электротранспорт\w*)",
    re.I,
)

TRANSPORT_ACTION_RE = re.compile(
    r"(?:не\s+(?:курсу\w*|їд\w*|ед\w*|ходит|ходять|працю\w*|работа\w*)|зупин\w*|останов\w*|призупин\w*|приостанов\w*|змін\w*\s+маршрут\w*|измен\w*\s+маршрут\w*|перекри\w*|перекры\w*|об'?їзд\w*|объезд\w*|тимчасов\w*|временн\w*|скороч\w*|сокращ\w*|віднов\w*|возобнов\w*|курсу\w*|на\s+маршрут\w*|№\s*\d+)",
    re.I,
)

PROMO_LINE_RE = re.compile(
    r"(?:підписатис\w*|подписаться|присоединиться|дивитись\s+графіки|смотреть\s+графики|t\.me/|https?://|@[\w_]{4,}|надіслати\s+новину|прислать\s+новость|реклама|зарядн\w*\s+станц\w*|зарядн\w*\s+станци\w*|переплачуват\w*|переплачиват\w*|промокод|знижк\w*|скидк\w*)",
    re.I,
)

CHANNEL_SIGNATURE_LINE_RE = re.compile(
    r"(?:^\s*⚓?\s*(?:ху[её]вая\s+одесса|xydessa)\b.*$)",
    re.I,
)

PROFANITY_RE = re.compile(
    r"(?:\b(?:на\s*ху[йяеёию]\w*|по\s*ху[йяеёию]\w*|ху[йяеёю][а-яіїєґ]*|о?ху[её]л\w*|о?пидор\w*|пидар\w*|підар\w*|пизд\w*|пізд\w*|бля[дт]\w*|блях\w*|ебан\w*|ёбан\w*|ебат\w*|ёбат\w*|ебл\w*|заеб\w*|заёб\w*|поеб\w*|уеб\w*|уёб\w*|вы[её]б\w*|разъ?[её]б\w*|сук[аи]\b|мудак\w*|гандон\w*|долбо[её]б\w*|шлюх\w*|мраз\w*))",
    re.I,
)

OFFTOPIC_NOTICE_RE = re.compile(
    r"(?:відеозвернен\w*|видеообращен\w*|метк\w*\s+должник\w*|наліпк\w*\s+боржник\w*|наклейк\w*\s+должник\w*|записал[аи]?\s+видео|поскандал\w*|бійк\w*|драк\w*)",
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
    "май": 5, "мая": 5,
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
  """Убирает # и _ для поиска слов, но СОХРАНЯЕТ переносы строк."""
  if not text:
    return ""
  s = re.sub(r"#", " ", text)
  s = re.sub(r"_+", " ", s)
  s = re.sub(r"[ \t]+", " ", s)
  s = re.sub(r" *\n *", "\n", s)
  return s.strip()


def log_msg(level, message):
  print(f"[{level}] {message}")


def get_kyiv_now():
  return datetime.now(timezone(timedelta(hours=2)))


def slots_to_hours(slots):
  """Преобразует 30-минутные слоты (0..47) в часовые (0..23) для обратной совместимости."""
  return sorted({s // 2 for s in slots if isinstance(s, int) and 0 <= s < 48})


def hours_to_slots(hours):
  """Преобразует часовые слоты (0..23) в 30-минутные (0..47)."""
  res = set()
  for h in hours or []:
    if isinstance(h, int) and 0 <= h < 24:
      res.add(h * 2)
      res.add(h * 2 + 1)
  return sorted(res)


def is_post_for_today(text, now_dt, post_dt=None):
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
  tomorrow_dt = now_dt.date() + timedelta(days=1)
  tom_d, tom_m = tomorrow_dt.day, tomorrow_dt.month
  tom_slots = defaultdict(set)

  for e in entries[-15:]:
    post_dt = e.get("dt")
    txt = e.get("text") or ""
    if not txt or post_dt is None:
      continue
    if post_dt.date() != now_dt.date():
      continue
    norm_txt = normalize_hashtags_for_matching(txt)
    head_norm = "\n".join(norm_txt.splitlines()[:6])
    has_tom_word = bool(TOMORROW_HEADER_RE.search(head_norm))
    has_tom_date = False
    explicit_dates = []
    for d_str, m_str, _ in DATE_IN_POST_RE.findall(head_norm):
      d_i, m_i = int(d_str), int(m_str)
      if 1 <= d_i <= 31 and 1 <= m_i <= 12:
        explicit_dates.append((d_i, m_i))
        if d_i == tom_d and m_i == tom_m:
          has_tom_date = True
    for m in UA_DATE_SPAN_RE.finditer(head_norm):
      d1 = int(m.group(1))
      d2 = int(m.group(2)) if m.group(2) else d1
      mon_raw = (m.group(3) or "").lower()
      for prefix, m_idx in UA_MONTHS_MAP.items():
        if mon_raw.startswith(prefix):
          for dd in range(min(d1, d2), max(d1, d2) + 1):
            explicit_dates.append((dd, m_idx))
          if m_idx == tom_m and tom_d in range(min(d1, d2), max(d1, d2) + 1):
            has_tom_date = True
    if explicit_dates and not has_tom_date:
      continue
    if not (has_tom_word or has_tom_date):
      continue

    slots_map, _ = extract_intervals_and_no_outage(norm_txt)
    for q, sls in slots_map.items():
      if sls:
        tom_slots[q].update(sls)

  return {q: sorted(tom_slots[q]) for q in ALL_QUEUES if tom_slots.get(q)}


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
  """Очищает текст оповещения: убирает рекламу, подписи каналов (до фильтра мата) и лишние хэштеги."""
  if not raw_text:
    return ""
  kept_lines = []
  for line in raw_text.splitlines():
    s = line.strip()
    if not s:
      continue
    if CHANNEL_SIGNATURE_LINE_RE.search(s):
      continue
    if PROMO_LINE_RE.search(normalize_hashtags_for_matching(s)):
      continue
    s = NOISE_HASHTAGS_RE.sub(" ", s)
    s = re.sub(r"^[➡️👉🔹🔸⚡💧🔥💡📢❗⚠️•\-–—]+\s*", "", s).strip()
    s = re.sub(r"[ \t]+", " ", s).strip()
    if len(s) >= 3:
      kept_lines.append(s)
  return "\n".join(kept_lines).strip()[:4000]


def classify_notice(text, default_category=None):
  """Изолированный классификатор городских оповещений с фильтром мата и бытового мусора."""
  if not text or len(text) < 20:
    return None
  norm_txt = normalize_hashtags_for_matching(text)
  if PROMO_LINE_RE.search(norm_txt):
    return None
  if PROFANITY_RE.search(norm_txt):
    return None
  if OFFTOPIC_NOTICE_RE.search(norm_txt):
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
    if WATER_ACTION_OR_ADDR_RE.search(norm_txt):
      return "water"
    return None

  if GAS_NOTICE_RE.search(norm_txt) or (
      REPAIR_WORK_RE.search(norm_txt)
      and re.search(r"(?:газ|газопостач|газоснабж|газопровод)", norm_txt, re.I)
  ):
    return "gas"

  if TRANSPORT_NOTICE_RE.search(norm_txt) and TRANSPORT_ACTION_RE.search(norm_txt):
    if not re.search(r"(?:дтп\s+без\s+перекрит|штраф\w*|парковк\w*|подорожчан\w*\s+проїзд)", norm_txt, re.I):
      return "transport"

  queues_mentioned = len(set(re.findall(r"\b[1-6]\.[12]\b", norm_txt)))
  if queues_mentioned >= 2:
    return None

  has_repair_or_emergency = bool(POWER_NOTICE_RE.search(norm_txt) or REPAIR_WORK_RE.search(norm_txt))
  has_light_context = bool(re.search(r"(?:світл|свет|електро|электро|дтек|дтэк|укренерго|укрэнерго|мереж|сетей)", norm_txt, re.I))
  has_address_or_district = bool(STREET_OR_DISTRICT_RE.search(norm_txt))

  if has_repair_or_emergency and has_light_context and has_address_or_district:
    return "power"

  if SCHEDULE_POST_FILTER_RE.search(norm_txt) or TOMORROW_HEADER_RE.search(norm_txt):
    return None

  if has_repair_or_emergency and has_light_context and re.search(r"(?:екстрені|экстренные|аварійн|аварийн|ремонт)", norm_txt, re.I):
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
  date_str = post_dt.strftime("%d.%m") if post_dt is not None else now_dt.strftime("%d.%m")
  ts_val = post_dt.timestamp() if post_dt is not None else now_dt.timestamp()

  notices_bucket.append({
      "category": category,
      "title": title,
      "text": cleaned,
      "date": date_str,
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
        "date": item.get("date", ""),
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
    if not re.search(r"(?:одес|област|дтек|укренерго
