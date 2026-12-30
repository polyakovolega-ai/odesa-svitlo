from collections import defaultdict
from concurrent.futures import ThreadPoolExecutor, as_completed
from datetime import datetime, timedelta, timezone
from zoneinfo import ZoneInfo

KYIV_TZ = ZoneInfo("Europe/Kyiv")
import hashlib
import threading
import html as html_lib
import io
import json
import os
import re
import subprocess
import tempfile
import time
import urllib.request

ALERTS_BASE = "https://alerts.energy/odeska-oblast/dtek-oblenergo"
ALERTS_TG_URL = "https://t.me/s/alertsenergy"

TG_SOURCES = [
    {"name": "tg_Sila_GO", "url": "https://t.me/s/Sila_GO"},
    {"name": "tg_svet_odessaa", "url": "https://t.me/s/svet_odessaa"},
    {"name": "tg_odesa_svitlo_svet1", "url": "https://t.me/s/odesa_svitlo_svet1"},
    {"name": "tg_xydessa", "url": "https://t.me/s/xydessa"},
    {"name": "tg_xydessa_live", "url": "https://t.me/s/xydessa_live"},
]

BACKUP_TG_SOURCES = [
    {"name": "backup_tg_svet_odessa", "url": "https://t.me/s/svet_odessa"},
    {"name": "backup_tg_odesa_svitlo", "url": "https://t.me/s/odesa_svitlo"},
    {"name": "backup_tg_dtek_odessa_info", "url": "https://t.me/s/dtek_odesa_info"},
    {"name": "backup_tg_odessa_svitlo", "url": "https://t.me/s/odessa_svitlo"},
]

NOTICES_TG_SOURCES = [
    {"name": "tg_infoxvodokanal", "url": "https://t.me/s/infoxvodokanal", "label": "Інфоксводоканал", "default_category": "water"},
    {"name": "tg_xydessa_live", "url": "https://t.me/s/xydessa_live", "label": "XYDESSA LIVE", "default_category": None},
    {"name": "tg_odesacityofficial", "url": "https://t.me/s/odesacityofficial", "label": "Одеса. Офіційно", "default_category": None},
    {"name": "tg_dtek_ua", "url": "https://t.me/s/dtek_ua", "label": "ДТЕК (офіційно)", "default_category": None, "only_odesa": True, "only_emergency": True},
    {"name": "tg_alertsenergy", "url": ALERTS_TG_URL, "label": "Alerts Energy", "default_category": None, "only_odesa": True, "only_emergency": True},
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


def fetch_alerts_energy_tg_snapshot(now_dt, prev_snap=None):
  """Лёгкий снимок ленты t.me/s/alertsenergy с фильтром по ДТЕК Одеські електромережі.
  Если в последних постах Одесса вытеснена другими областями (matches_count == 0),
  сохраняет последний непустой снимок из prev_snap с флагом stale_feed=True.
  """
  try:
    raw_html = fetch_url_text(ALERTS_TG_URL, referer="https://t.me/", timeout=10, retries=3, retry_delay=0.6)
    entries = extract_tg_entries(raw_html)
    dtek_odesa = []
    for e in entries:
      txt = (e.get("text") or "").strip()
      if not txt:
        continue
      if re.search(r"Одеська область", txt, re.I) and re.search(r"ДТЕК Одеські електромережі", txt, re.I):
        dtek_odesa.append(e)

    latest = dtek_odesa[-1] if dtek_odesa else None
    latest_text = (latest.get("text") or "").strip() if latest else ""
    latest_dt = latest.get("dt") if latest else None
    emergency_mention = bool(
        latest_text
        and re.search(r"аварійн\w*\s+відключен|екстрені\s+відключен", latest_text, re.I)
        and not re.search(r"скасован", latest_text, re.I)
    )
    if not dtek_odesa and isinstance(prev_snap, dict) and prev_snap.get("latest_message"):
      return {
          "ok": True,
          "source": "tg_alertsenergy_dtek_odesa",
          "url": ALERTS_TG_URL,
          "checked_at": now_dt.isoformat(timespec="seconds"),
          "last_updated": prev_snap.get("last_updated"),
          "emergency_mention": bool(prev_snap.get("emergency_mention")),
          "matches_count": 0,
          "stale_feed": True,
          "latest_message": prev_snap.get("latest_message"),
          "content_hash": prev_snap.get("content_hash"),
      }

    return {
        "ok": True,
        "source": "tg_alertsenergy_dtek_odesa",
        "url": ALERTS_TG_URL,
        "checked_at": now_dt.isoformat(timespec="seconds"),
        "last_updated": latest_dt.isoformat(timespec="seconds") if latest_dt else None,
        "emergency_mention": emergency_mention,
        "matches_count": len(dtek_odesa),
        "stale_feed": False,
        "latest_message": latest_text[:500] if latest_text else None,
        "content_hash": hashlib.sha256(latest_text.encode("utf-8")).hexdigest()[:16] if latest_text else None,
    }
  except Exception as e:
    return {
        "ok": False,
        "source": "tg_alertsenergy_dtek_odesa",
        "url": ALERTS_TG_URL,
        "checked_at": now_dt.isoformat(timespec="seconds"),
        "error": f"{type(e).__name__}: {e}",
    }


def is_schedule_slots_sane(slots_map, max_heavy_queues=3, heavy_threshold=36):
  """Санитарная проверка: отсекает инвертированные/битые таблицы картинок,
  где у >= max_heavy_queues очередей >= heavy_threshold слотов (>= 18 ч) без света.
  """
  if not isinstance(slots_map, dict) or not slots_map:
    return False, ["empty_slots_map"]
  heavy = []
  for q in ALL_QUEUES:
    raw = slots_map.get(q)
    if not raw:
      continue
    clean = {int(s) for s in raw if isinstance(s, (int, float)) and 0 <= int(s) < 48}
    if len(clean) >= heavy_threshold:
      heavy.append(f"{q}:{len(clean)}/48")
  if len(heavy) >= max_heavy_queues:
    return False, [f"mass_heavy_outage({len(heavy)}): " + ", ".join(heavy[:6])]
  contiguous_6 = []
  for q in ("6.1", "6.2"):
    raw = slots_map.get(q) or []
    clean = sorted({int(s) for s in raw if isinstance(s, (int, float)) and 0 <= int(s) < 48})
    if len(clean) >= 24 and (clean[-1] - clean[0] + 1) == len(clean):
      contiguous_6.append(f"{q}:{len(clean)}")
  if len(contiguous_6) == 2:
    return False, ["contiguous_6x_block:" + ",".join(contiguous_6)]
  return True, []

SAMPLE_NOISE_LINE_RE = re.compile(
    r"(?:ху[её]вая\s+одесса|xydessa\s*\|\s*live|афиша\s*\|\s*прислать|прислать\s+новость|подписаться|обновления\s+графиков\s+публикуются|^[\W_\s|\/\\=~-]{1,6}$)",
    re.I,
)

def sanitize_sample_text(raw_sample, max_len=350):
  if not raw_sample:
    return ""
  cleaned_lines = []
  for ln in str(raw_sample).splitlines():
    s = ln.strip()
    if not s:
      continue
    if SAMPLE_NOISE_LINE_RE.search(s):
      continue
    # Drop lines with almost no letters/digits (OCR garbage)
    alnum = sum(ch.isalnum() for ch in s)
    if len(s) >= 4 and alnum / float(len(s)) < 0.45:
      continue
    cleaned_lines.append(s)
  out = "\n".join(cleaned_lines).strip()
  return out[:max_len]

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
    r"(?:екстрені\s+відключення\s+скасовано|экстренные\s+отключения\s+отменены|повертаємося\s+до\s+графік|возвращаемся\s+к\s+график|скасовано\s+екстрені|отменены\s+экстренные|відбій\s+екстрених|отбой\s+экстренных|графіки\s+діють|графики\s+действуют|повернення\s+до\s+графік|возвращение\s+к\s+график|екстрені\s+знято|экстренные\s+сняты|обмеження\s+скасовано|ограничения\s+отменены)",
    re.I,
)

NO_OUTAGE_RE = re.compile(
    r"(без\s+відключ\w*|без\s+отключ\w*|відключ\w*\s+немає|отключ\w*\s+нет|світло\s+є\s+весь\s+день)",
    re.I,
)

GLOBAL_CANCEL_RE = re.compile(
    r"(?:відключенн\w*\s+(?:на\s+сьогодні\s+|до\s+кінця\s+доби\s+)?скасован\w*"
    r"|відключення\s+скасовано"
    r"|отключени\w*\s+(?:на\s+сегодня\s+|до\s+конца\s+(?:дня|суток)\s+)?отменен\w*"
    r"|скасувал\w*\s+(?:графік\w*|відключенн\w*)"
    r"|отменил\w*\s+(?:график\w*|отключени\w*)"
    r"|до\s+кінця\s+(?:доби|дня)\s+без\s+відключ\w*"
    r"|до\s+конца\s+(?:дня|суток)\s+без\s+отключ\w*)",
    re.I,
)

QUEUE_LIST_RE = re.compile(
    r"(?:черг[аиуі]|очеред[ьи]|групп[аы]|gpv|гпв)?\s*([1-6]\.[12](?:\s*(?:,|та|і|й|&|/|;|\s+)\s*[1-6]\.[12])*)(?:\s*(?:черг[аиуі]|очеред[ьи]|групп[аы]))?",
    re.I,
)

TIME_RANGE_RE = re.compile(
    r"(?:з|с|від)?\s*([01]?\d|2[0-4])[:\.]([0-5]\d)\s*(?:[-–—~]|до|по)\s*([01]?\d|2[0-4])[:\.]([0-5]\d)",
    re.I,
)

HOUR_SLOT_RE = re.compile(
    r"(?:з|с|від)?\s*([01]?\d|2[0-3])[:\.]([0-5]\d)\s*(?:[-–—~]|до|по)\s*([01]?\d|2[0-4])[:\.]([0-5]\d)\b[^\n.;]{0,90}",
    re.I,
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
    r"(?:тролейбус\w*|троллейбус\w*|трамва[йяюїє]\w*|автобус\w*|маршрут\w*\s+(?:№|\d+|рух|движен|змін|измен|тимчас|времен|об'?їзд|объезд|скороч|сокращ|віднов|возобнов|зупин|останов|призупин|приостанов)|(?:рух|движен\w*)\s+(?:транспорт\w*|тролейбус\w*|троллейбус\w*|трамва\w*|автобус\w*|маршрут\w*)|перекрит\w*\s+(?:рух|движен|вул|ул|просп|пров|пер|дорог|проїзд|проезд)|перекрыт\w*\s+(?:движен|ул|просп|пер|дорог|проезд)|\bоб'?їзд\b|\bобъезд\b(?!н)|одесміськелектротранс|одесгорэлектротранс|огэт|омет|електротранспорт\w*|электротранспорт\w*)",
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
    r"(?:відеозвернен\w*|видеообращен\w*|метк\w*\s+должник\w*|наліпк\w*\s+боржник\w*|наклейк\w*\s+должник\w*|записал[аи]?\s+видео|поскандал\w*|бійк\w*|драк\w*|повітрян\w*\s+тривог\w*|воздушн\w*\s+тревог\w*|відбій\s+тривог\w*|отбой\s+тревог\w*|прогноз\s+погод\w*|штормов\w*\s+попереджен\w*)",
    re.I,
)

BUILDING_REPAIR_NOISE_RE = re.compile(
    r"(?:капітальн\w*\s+ремонт\w*|капитальн\w*\s+ремонт\w*|ліце[йюї]\w*|лице[йю]\w*|школ[аиуі]\w*|дитяч\w*\s+сад\w*|детск\w*\s+сад\w*|фасад\w*|покрівл\w*|кровл\w*|утепленн\w*|будівельн\w*\s+роб\w*|строительн\w*\s+работ\w*|благоустр[іо]й\w*|озелененн\w*|асфальт\w*|тротуар\w*)",
    re.I,
)

POWER_NETWORK_CONTEXT_RE = re.compile(
    r"(?:електропостач\w*|электроснабж\w*|електромереж\w*|электросет\w*|підстанц\w*|подстанц\w*|трансформатор\w*|знеструмл\w*|обесточ\w*|відключ\w*|отключ\w*|вимкн\w*|выключ\w*|світло\s+буде\s+відсутн\w*|света\s+не\s+будет|без\s+світла|без\s+света|аварійн\w*\s+відключ\w*|екстрені\s+відключ\w*)",
    re.I,
)

MILITARY_OR_BUVET_NOISE_RE = re.compile(
    r"(?:ракет\w*|ппо|протиповітрян\w*|противовоздушн\w*|розвідк\w*|разведк\w*|атак\w*|удар\w*|зеленськ\w*|путін\w*|насамс\w*|nasams|бювет\w*|свердловин\w*|артезіан\w*|припинення\s+вогню)",
    re.I,
)

WATER_OUTAGE_ACTION_RE = re.compile(
    r"(?:відключ\w*|отключ\w*|вимкн\w*|выключ\w*|призупин\w*|приостанов\w*|аварі\w*|авари\w*|ремонт\w*|прорив\w*|витік\w*|утечк\w*|без\s+вод\w*|віднов\w*|возобнов\w*|подач\w*\s+вод\w*|з'?явил\w*\s+вод\w*|появил\w*\s+вод\w*)",
    re.I,
)

ODESA_REGION_RE = re.compile(
    r"(?:одес\w*|південн\w*|южн\w*|чорноморськ\w*|черноморск\w*|ізмаїл\w*|измаил\w*|білгород-дністровськ\w*|белгород-днестровск\w*|котовськ\w*|пос[её]лок\w*|пересипськ\w*)",
    re.I,
)

DTEK_EMERGENCY_ACTION_RE = re.compile(
    r"(?:екстрені|экстренные|аварійн\w*|аварийн\w*|графіки\s+не\s+діють|графики\s+не\s+действуют|відновлен\w*|восстановлен\w*|повертаємося\s+до\s+графік|возвращаемся\s+к\s+график|ремонтн\w*\s+роб\w*|ремонтн\w*\s+работ\w*|знеструмл\w*|обесточен\w*)",
    re.I,
)

DTEK_POLITICS_NOISE_RE = re.compile(
    r"(?:зеленськ\w*|путін\w*|трамп\w*|парламент\w*|верховн\w*\s+рад\w*|кабмін\w*|кабмин\w*|переговор\w*|саміт\w*|саммит\w*|вибор\w*|выбор\w*|законопро[еє]кт\w*|брифінг\w*|брифинг\w*|депутат\w*|санкці\w*|санкци\w*)",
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
  return datetime.now(KYIV_TZ)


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


def merge_slots_preserving_past(prev_sls, new_sls, cutoff_slot, preserve_past=True):
  """Сохраняет уже прошедшие слоты суток (< cutoff_slot) из предыдущего schedule.json,
  обновляя только текущий и будущие слоты (>= cutoff_slot)."""
  clean_new = {s for s in (new_sls or []) if isinstance(s, int) and 0 <= s < 48}
  if not preserve_past or cutoff_slot <= 0:
    return sorted(clean_new)
  clean_prev = {s for s in (prev_sls or []) if isinstance(s, int) and 0 <= s < 48}
  past = {s for s in clean_prev if s < cutoff_slot}
  future = {s for s in clean_new if s >= cutoff_slot}
  return sorted(past | future)


def _extract_dates_from_text_part(part, norm_part):
  found = []
  for d_str, m_str, _ in DATE_IN_POST_RE.findall(part):
    d_i, m_i = int(d_str), int(m_str)
    if 1 <= d_i <= 31 and 1 <= m_i <= 12:
      found.append((d_i, m_i))
  for m in UA_DATE_SPAN_RE.finditer(norm_part):
    d1 = int(m.group(1))
    d2 = int(m.group(2)) if m.group(2) else d1
    mon_raw = (m.group(3) or "").lower()
    month_num = None
    for prefix, m_idx in UA_MONTHS_MAP.items():
      if mon_raw.startswith(prefix):
        month_num = m_idx
        break
    if month_num:
      for dd in range(min(d1, d2), max(d1, d2) + 1):
        found.append((dd, month_num))
  return found


def is_post_for_today(text, now_dt, post_dt=None):
  today_d, today_m = now_dt.day, now_dt.month
  head = "\n".join((text or "").splitlines()[:8])
  norm_head = normalize_hashtags_for_matching(head)
  head_dates = _extract_dates_from_text_part(head, norm_head) if text else []
  has_today_date = (today_d, today_m) in head_dates

  if post_dt is not None:
    age_hours = (now_dt - post_dt).total_seconds() / 3600.0
    if age_hours > 20:
      return False
    # После полуночи вечерний пост со вчерашней датой и пометкой "на завтра, DD.MM" уже относится к сегодняшнему дню
    if post_dt.date() < now_dt.date() and not (has_today_date and age_hours <= 12):
      return False

  if not text:
    return post_dt is not None and post_dt.date() == now_dt.date()

  if TOMORROW_HEADER_RE.search(norm_head) and not has_today_date:
    return False

  if head_dates and not has_today_date:
    return False

  return True


def extract_tomorrow_obs_from_entries(entries, now_dt, source_name="tg", is_secondary=False):
  """Извлекает последнее текстовое расписание на завтра по каждой очереди (без склейки старых и новых постов)."""
  tomorrow_dt = now_dt.date() + timedelta(days=1)
  tom_d, tom_m = tomorrow_dt.day, tomorrow_dt.month
  tom_obs = {}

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
    explicit_dates = _extract_dates_from_text_part(head_norm, head_norm)
    has_tom_date = (tom_d, tom_m) in explicit_dates
    if explicit_dates and not has_tom_date:
      continue
    if not (has_tom_word or has_tom_date):
      continue

    slots_map, no_out_map = extract_intervals_and_no_outage(norm_txt)
    e_ts = post_dt.timestamp()
    for q, sls in slots_map.items():
      if sls and q in ALL_QUEUES:
        prev = tom_obs.get(q)
        if prev is None or e_ts >= prev["ts"]:
          tom_obs[q] = {
              "source": source_name,
              "ts": e_ts,
              "slots": set(sls),
              "no_outage": False,
              "is_secondary": is_secondary,
              "origin": "text",
          }
    for q, w in no_out_map.items():
      if q in ALL_QUEUES and not slots_map.get(q):
        prev = tom_obs.get(q)
        if prev is None or e_ts >= prev["ts"]:
          tom_obs[q] = {
              "source": source_name,
              "ts": e_ts,
              "slots": set(),
              "no_outage": True,
              "is_secondary": is_secondary,
              "origin": "text",
          }

  return tom_obs


def extract_tomorrow_queues_from_entries(entries, now_dt):
  obs = extract_tomorrow_obs_from_entries(entries, now_dt)
  return {q: sorted(o["slots"]) for q, o in obs.items() if o.get("slots")}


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

  if MILITARY_OR_BUVET_NOISE_RE.search(norm_txt) and not WATER_OUTAGE_ACTION_RE.search(norm_txt):
    return None

  head_for_repair = "\n".join(norm_txt.splitlines()[:5])[:450]
  if BUILDING_REPAIR_NOISE_RE.search(head_for_repair):
    has_explicit_power_work = bool(
        re.search(
            r"(?:аварійн\w*\s+(?:відключ\w*|роб\w*)|екстрені\s+відключ\w*|планов\w*\s+(?:відключ\w*|ремонт\w*\s+мереж)|знеструмл\w*|світло\s+буде\s+відсутн\w*|підстанц\w*|трансформатор\w*)",
            norm_txt,
            re.I,
        )
    )
    if not has_explicit_power_work:
      return None

  if default_category == "water":
    if MILITARY_OR_BUVET_NOISE_RE.search(norm_txt) and not re.search(r"(?:аварі\w*|авари\w*|прорив\w*|витік\w*|утечк\w*|відключ\w*|отключ\w*)", norm_txt, re.I):
      return None
    return (
        "water"
        if (
            WATER_OUTAGE_ACTION_RE.search(norm_txt)
            and re.search(
                r"(?:вод|водічк|водичк|водоканал|водопостач|водоснабж|водопровод)",
                norm_txt,
                re.I,
            )
        )
        else None
    )

  if WATER_NOTICE_RE.search(norm_txt) or (
      REPAIR_WORK_RE.search(norm_txt)
      and re.search(r"\b(?:вод[аиуіоює]|водічк\w*|водичк\w*|водоканал\w*|водопостач\w*|водоснабж\w*|водопровод\w*)\b", norm_txt, re.I)
  ):
    if WATER_OUTAGE_ACTION_RE.search(norm_txt) and WATER_ACTION_OR_ADDR_RE.search(norm_txt):
      return "water"
    return None

  if GAS_NOTICE_RE.search(norm_txt) or (
      REPAIR_WORK_RE.search(norm_txt)
      and re.search(r"(?:газ|газопостач|газоснабж|газопровод)", norm_txt, re.I)
  ):
    return "gas"

  if TRANSPORT_NOTICE_RE.search(norm_txt) and TRANSPORT_ACTION_RE.search(norm_txt):
    has_public_transit_kw = bool(
        re.search(
            r"(?:тролейбус\w*|троллейбус\w*|трамва[йяюїє]\w*|автобус\w*|маршрут\w*|одесміськелектротранс|одесгорэлектротранс|огэт|омет|електротранспорт\w*|электротранспорт\w*)",
            norm_txt,
            re.I,
        )
    )
    is_road_accident = bool(
        re.search(
            r"(?:\bдтп\b|аварі\w*\s+(?:на|за\s+участ)|авари\w*\s+(?:на|с\s+участ)|скорая|швидка|отбойник|відбійник|объездн\w*|об'?їзн\w*|столкнул\w*|зіткнул\w*|въехал\w*|в'?їхал\w*|улетел\w*|перевернул\w*|сбил\w*|збив\w*)",
            norm_txt,
            re.I,
        )
    )
    if (not is_road_accident or has_public_transit_kw) and not re.search(
        r"(?:дтп\s+без\s+перекрит|штраф\w*|парковк\w*|подорожчан\w*\s+проїзд)",
        norm_txt,
        re.I,
    ):
      return "transport"

  queues_mentioned = len(set(re.findall(r"\b[1-6]\.[12]\b", norm_txt)))
  if queues_mentioned >= 2:
    return None

  has_repair_or_emergency = bool(POWER_NOTICE_RE.search(norm_txt) or REPAIR_WORK_RE.search(norm_txt))
  has_light_context = bool(re.search(r"(?:світл|свет|електро|электро|дтек|дтэк|укренерго|укрэнерго|мереж|сетей)", norm_txt, re.I))
  has_address_or_district = bool(STREET_OR_DISTRICT_RE.search(norm_txt))

  if has_repair_or_emergency and has_light_context and has_address_or_district:
    return "power"

  if SCHEDULE_POST_FILTER_RE.search(norm_txt) or (TOMORROW_HEADER_RE.search(norm_txt) and not re.search(r"(?:ремонт|аварі|авари|відключ|отключ)", norm_txt, re.I)):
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



def detect_global_today_cancel(entries, now_dt):
  """Returns latest timestamp (float) of today's global outage cancellation post, or 0.0."""
  latest_ts = 0.0
  for e in entries[-50:]:
    post_dt = e.get("dt")
    txt = e.get("text") or ""
    if not txt or post_dt is None:
      continue
    if post_dt.date() != now_dt.date():
      continue
    age_hours = (now_dt - post_dt).total_seconds() / 3600.0
    if age_hours > 18.0 or age_hours < -1.0:
      continue
    norm_txt = normalize_hashtags_for_matching(txt)
    if TOMORROW_HEADER_RE.search(norm_txt) and not TODAY_WORD_RE.search(norm_txt):
      continue
    if GLOBAL_CANCEL_RE.search(norm_txt):
      ts_val = post_dt.timestamp()
      if ts_val > latest_ts:
        latest_ts = ts_val
  return latest_ts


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


_GEMINI_CACHE_LOCK = threading.Lock()
_GEMINI_IMG_CACHE = {}
_GEMINI_MAX_CALLS_PER_RUN = 6
_GEMINI_CALLS_USED = 0


def reset_gemini_run_budget(max_calls=6):
  global _GEMINI_CALLS_USED, _GEMINI_MAX_CALLS_PER_RUN
  with _GEMINI_CACHE_LOCK:
    _GEMINI_CALLS_USED = 0
    _GEMINI_MAX_CALLS_PER_RUN = max(1, int(max_calls))


def parse_image_with_gemini(img_bytes, post_text="", now_dt=None, post_dt=None):
  global _GEMINI_CALLS_USED
  api_key = os.environ.get("GEMINI_API_KEY", "").strip()
  if not api_key or not img_bytes:
    return None, None, None
  try:
    import base64
    if now_dt is None:
      now_dt = get_kyiv_now()

    img_hash = hashlib.sha256(img_bytes).hexdigest()
    with _GEMINI_CACHE_LOCK:
      if img_hash in _GEMINI_IMG_CACHE:
        cached = _GEMINI_IMG_CACHE[img_hash]
        return (
            {q: set(sls) for q, sls in (cached.get("slots") or {}).items()},
            defaultdict(int, cached.get("no_outage") or {}),
            cached.get("target_day"),
        )
      if _GEMINI_CALLS_USED >= _GEMINI_MAX_CALLS_PER_RUN:
        return None, None, None
      _GEMINI_CALLS_USED += 1

    b64_img = base64.b64encode(img_bytes).decode("ascii")
    today_str = now_dt.strftime("%Y-%m-%d")
    tom_str = (now_dt.date() + timedelta(days=1)).strftime("%Y-%m-%d")
    post_dt_str = post_dt.strftime("%Y-%m-%d %H:%M") if post_dt is not None else "unknown"

    prompt = (
        "Ты умный аналитик-парсер графиков отключений света для Одессы (ДТЕК). "
        f"Текущая дата и время (Киев): {now_dt.strftime('%Y-%m-%d %H:%M')}. Сегодня: {today_str}, завтра: {tom_str}. "
        f"Время публикации поста: {post_dt_str}. "
        "Определи: 1) Является ли изображение графиком отключений по очередям 1.1..6.2 (или текстовым расписанием/таблицей с любыми значками, якорями, молниями, отметками, легендой или половинками часа). "
        'Если это НЕ график отключений (мем, новость, реклама, фото места/транспорта), верни {"is_schedule": false}. '
        "2) К какому дню относится сам график ('today', 'tomorrow' или 'other'), игнорируя мелкие подписи об обновлении. "
        "3) Для очередей 1.1, 1.2, 2.1, 2.2, 3.1, 3.2, 4.1, 4.2, 5.1, 5.2, 6.1, 6.2 определи точные интервалы гарантированного отключения света "
        "в формате HH:MM-HH:MM (с точностью до 30 минут, например 17:30-21:30). Учитывай легенду, значки молний/якорей и половины часа. "
        'Отвечай СТРОГО JSON вида: {"is_schedule": true, "day": "today", "queues": {"1.1": ["06:00-09:30", "17:30-21:00"]}, "no_outage": ["3.1"]}'
    )
    if post_text:
      prompt += f"\nТекст поста: {post_text[:400]}"
    payload = {
        "contents": [{"parts": [{"text": prompt}, {"inline_data": {"mime_type": "image/jpeg", "data": b64_img}}]}],
        "generationConfig": {"temperature": 0, "responseMimeType": "application/json"},
    }
    url = f"https://generativelanguage.googleapis.com/v1beta/models/gemini-2.5-flash:generateContent?key={api_key}"
    req = urllib.request.Request(url, data=json.dumps(payload).encode("utf-8"), headers={"Content-Type": "application/json"}, method="POST")
    with urllib.request.urlopen(req, timeout=16) as resp:
      raw_resp = json.loads(resp.read().decode("utf-8"))
    candidates = raw_resp.get("candidates") or []
    if not candidates:
      return None, None, None
    parts = ((candidates[0].get("content") or {}).get("parts")) or []
    text_out = "".join(p.get("text", "") for p in parts if isinstance(p, dict)).strip()
    if not text_out:
      return None, None, None
    cleaned = re.sub(r"^```(?:json)?\s*|\s*```$", "", text_out, flags=re.I | re.S).strip()
    parsed = json.loads(cleaned)
    if not isinstance(parsed, dict):
      return None, None, None
    if parsed.get("is_schedule") is False:
      with _GEMINI_CACHE_LOCK:
        _GEMINI_IMG_CACHE[img_hash] = {"slots": {}, "no_outage": {}, "target_day": "ignore"}
      return None, None, "ignore"

    raw_day = str(parsed.get("day") or "").strip().lower()
    if raw_day in ("tomorrow", "завтра", tom_str):
      resolved_day = "tomorrow"
    elif raw_day in ("today", "сегодня", "сьогодні", today_str):
      resolved_day = "today"
    elif raw_day in ("other", "past", "yesterday", "ignore"):
      resolved_day = "ignore"
    else:
      resolved_day = None

    found_slots = defaultdict(set)
    explicit_no_outage = defaultdict(int)
    q_map = parsed.get("queues")
    if isinstance(q_map, dict):
      for q, items in q_map.items():
        if q in ALL_QUEUES and isinstance(items, list):
          for item in items:
            if isinstance(item, str):
              for tm in TIME_RANGE_RE.finditer(item):
                sh, sm, eh, em = map(int, tm.groups())
                for s in time_range_to_slots(sh, sm, eh, em):
                  found_slots[q].add(s)
            elif isinstance(item, int) and 0 <= item < 24:
              found_slots[q].add(item * 2)
              found_slots[q].add(item * 2 + 1)
    no_out = parsed.get("no_outage")
    if isinstance(no_out, list):
      for q in no_out:
        if q in ALL_QUEUES:
          explicit_no_outage[q] += 1

    if not found_slots and not explicit_no_outage and resolved_day is None:
      return None, None, None

    with _GEMINI_CACHE_LOCK:
      _GEMINI_IMG_CACHE[img_hash] = {
          "slots": {q: sorted(sls) for q, sls in found_slots.items()},
          "no_outage": dict(explicit_no_outage),
          "target_day": resolved_day,
      }
    return found_slots, explicit_no_outage, resolved_day
  except Exception as e:
    log_msg("WARN", f"Gemini fallback error: {type(e).__name__}: {e}")
    return None, None, None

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


def run_tesseract(img_bytes, psm="6"):
  try:
    suffix = ".png" if (img_bytes and img_bytes.startswith(b"\x89PNG")) else ".jpg"
    with tempfile.NamedTemporaryFile(suffix=suffix, delete=False) as tmp:
      tmp.write(img_bytes)
      tmp_path = tmp.name
    try:
      proc = subprocess.run(
          ["tesseract", tmp_path, "stdout", "-l", "ukr+rus", "--psm", str(psm)],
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



HEADER_META_LINE_RE = re.compile(
    r"(?:оновлен\w*|обновлен\w*|дані\s+отримано|данные\s+получены|станом\s+на|по\s+состоянию\s+на)",
    re.I,
)

TODAY_WORD_RE = re.compile(r"\b(?:сьогодні|сегодня)\b", re.I)

_PIL_WARNED = False


def _find_even_grid_lines(cands, count, min_step, max_step):
  if len(cands) < count - 2:
    return None, 1e9, 0
  best = None
  best_err = 1e9
  best_hits = 0
  n = len(cands)
  for i in range(n):
    c_i = cands[i]
    for j in range(i + 1, n):
      step = (cands[j] - c_i) / float(count - 1)
      if step < min_step or step > max_step:
        continue
      err = 0.0
      hits = 0
      seq = []
      for k in range(count):
        target = c_i + k * step
        closest = min(cands, key=lambda c: abs(c - target))
        d = abs(closest - target)
        if d <= 2.6:
          seq.append(closest)
          err += d
          hits += 1
        else:
          seq.append(int(round(target)))
          err += 4.5
      if hits >= count - 2 and err < best_err:
        best_err = err
        best = seq
        best_hits = hits
  return best, best_err, best_hits


def _detect_thin_lines_1d(gray_bytes, w, h, horizontal=True, y_min=0, y_max=None):
  if y_max is None:
    y_max = h
  if horizontal:
    n_len = h
    m_len = w
    step_m = 2 if m_len > 500 else 1
    samples_m = (m_len + step_m - 1) // step_m
    scores = [0.0] * n_len
    for y in range(2, n_len - 2):
      row_c = y * w
      row_p = (y - 2) * w
      row_n = (y + 2) * w
      cnt = 0
      for x in range(0, m_len, step_m):
        if (gray_bytes[row_p + x] + gray_bytes[row_n + x]) - 2 * gray_bytes[row_c + x] > 8:
          cnt += 1
      scores[y] = cnt / float(samples_m)
  else:
    n_len = w
    y0 = max(0, y_min)
    y1 = min(h, y_max)
    m_len = y1 - y0
    if m_len <= 10:
      return []
    step_m = 2 if m_len > 300 else 1
    samples_m = (m_len + step_m - 1) // step_m
    scores = [0.0] * n_len
    row_offs = [y * w for y in range(y0, y1, step_m)]
    for x in range(2, n_len - 2):
      cnt = 0
      xm = x - 2
      xp = x + 2
      for ro in row_offs:
        if (gray_bytes[ro + xm] + gray_bytes[ro + xp]) - 2 * gray_bytes[ro + x] > 8:
          cnt += 1
      scores[x] = cnt / float(samples_m)

  cands = []
  i = 2
  while i < n_len - 2:
    if scores[i] > 0.22:
      j = i
      best_idx = i
      best_val = scores[i]
      while j < n_len - 2 and scores[j] > 0.22:
        if scores[j] > best_val:
          best_val = scores[j]
          best_idx = j
        j += 1
      cands.append(best_idx)
      i = j
    else:
      i += 1
  return cands


def _crop_header_for_ocr(im, y_cut, invert_dark=False):
  try:
    from PIL import Image, ImageOps
  except ImportError:
    return b""
  w, h = im.size
  crop_h = max(28, min(h, int(y_cut)))
  if crop_h < 24:
    return b""
  hdr = im.crop((0, 0, w, crop_h)).convert("L")
  if invert_dark:
    hdr = ImageOps.invert(hdr)
  if hdr.height < 140:
    hdr = hdr.resize((hdr.width * 2, hdr.height * 2), Image.BILINEAR)
  buf = io.BytesIO()
  hdr.save(buf, format="PNG")
  return buf.getvalue()


def parse_schedule_table_image(img_bytes):
  """Универсальный пиксельный парсер таблиц графиков 12x24 (на чистом Pillow, без numpy).
  Поддерживает тёмную тепловую карту («Сила Громади», вкл. приглушённое прошлое),
  светлые таблицы ДТЕК с молниями и подсветкой, «Одесса как она есть» и таблицы с якорями.
  """
  global _PIL_WARNED
  try:
    from PIL import Image
  except ImportError:
    if not _PIL_WARNED:
      log_msg("WARN", "Pillow не установлен — пиксельный парсер таблиц пропущен (pip install pillow)")
      _PIL_WARNED = True
    return None

  try:
    im = Image.open(io.BytesIO(img_bytes)).convert("RGB")
  except Exception:
    return None

  w, h = im.size
  if w < 400 or h < 250:
    return None

  orig_im = im
  scale_ratio = 1.0
  if w > 1100:
    scale_ratio = 1000.0 / w
    im = im.resize((1000, max(200, int(round(h * scale_ratio)))), Image.BILINEAR)
    w, h = im.size

  rgb = im.tobytes()
  gray = im.convert("L").tobytes()

  sample_lums = gray[::16]
  mean_lum = sum(sample_lums) / float(len(sample_lums) or 1)

  # --- Ветка 1: Тёмная тепловая карта (Сила Громади) ---
  if mean_lum < 105.0:
    step_x = 2
    samples_x = (w + step_x - 1) // step_x
    grid_ys = []
    for y in range(h):
      row_base = y * w * 3
      cnt = 0
      for x in range(0, w, step_x):
        p = row_base + x * 3
        r, g, b = rgb[p], rgb[p + 1], rgb[p + 2]
        if (r > g + 22 and r > b + 15 and r > 70) or (g > r + 7 and b - g < 8 and 30 < g < 140):
          cnt += 1
      if cnt / float(samples_x) > 0.48:
        grid_ys.append(y)

    if len(grid_ys) < 120:
      return None
    y_top, y_bot = grid_ys[0], grid_ys[-1]
    gh = y_bot - y_top + 1
    if gh < h * 0.28 or gh > h * 0.85:
      return None

    step_y = 2
    samples_y = (gh + step_y - 1) // step_y
    grid_xs = []
    for x in range(w):
      cnt = 0
      x3 = x * 3
      for y in range(y_top, y_bot + 1, step_y):
        p = y * w * 3 + x3
        r, g, b = rgb[p], rgb[p + 1], rgb[p + 2]
        if (r > g + 22 and r > b + 15 and r > 70) or (g > r + 7 and b - g < 8 and 30 < g < 140):
          cnt += 1
      if cnt / float(samples_y) > 0.48:
        grid_xs.append(x)

    if len(grid_xs) < 200:
      return None
    x_left, x_right = grid_xs[0], grid_xs[-1]
    gw = x_right - x_left + 1
    if gw < w * 0.42:
      return None
    aspect = gw / float(gh)
    if not (0.85 <= aspect <= 2.6):
      return None

    row_h = gh / 12.0
    slot_w = gw / 48.0
    valid_cells = 0
    total_cells = 12 * 48
    slots_map = {}
    no_outage = []

    for qi, q in enumerate(ALL_QUEUES):
      cy0 = int(y_top + (qi + 0.25) * row_h)
      cy1 = max(cy0 + 1, int(y_top + (qi + 0.75) * row_h))
      q_off = []
      for s in range(48):
        cx0 = int(x_left + (s + 0.25) * slot_w)
        cx1 = max(cx0 + 1, int(x_left + (s + 0.75) * slot_w))
        n_pix = 0
        n_red = 0
        n_green = 0
        for y in range(cy0, cy1):
          rb = y * w * 3
          for x in range(cx0, cx1):
            p = rb + x * 3
            r, g, b = rgb[p], rgb[p + 1], rgb[p + 2]
            n_pix += 1
            if r > g + 22 and r > b + 15 and r > 70:
              n_red += 1
            elif g > r + 7 and b - g < 8 and 30 < g < 140:
              n_green += 1
        if n_pix > 0:
          red_frac = n_red / float(n_pix)
          green_frac = n_green / float(n_pix)
          if red_frac > 0.35 or green_frac > 0.35:
            valid_cells += 1
          if red_frac > 0.35:
            q_off.append(s)
      slots_map[q] = q_off
      if not q_off:
        no_outage.append(q)

    if valid_cells / float(total_cells) < 0.85:
      return None

    # Отрезаем полоску цифр «00 01 02 ... 24» прямо над сеткой, оставляя шапку с датой
    header_cut = max(40, int(y_top - row_h * 0.72))
    orig_cut = int(round(header_cut / scale_ratio))
    return {
        "slots": slots_map,
        "no_outage": no_outage,
        "kind": "dark_heatmap",
        "y_top": orig_cut,
        "header_bytes": _crop_header_for_ocr(orig_im, orig_cut, invert_dark=True),
    }

  # --- Ветка 2: Светлые таблицы с сеткой 12x24 (ДТЕК / Одесса как она есть / Якоря) ---
  cands_y = _detect_thin_lines_1d(gray, w, h, horizontal=True)
  y_seq, y_err, y_hits = _find_even_grid_lines(cands_y, 13, max(16.0, h * 0.03), h * 0.085)
  if not y_seq or y_hits < 11 or y_err > 18.0:
    return None

  y0, y1 = y_seq[0], y_seq[-1]
  if (y1 - y0) < h * 0.42:
    return None

  cands_x = _detect_thin_lines_1d(gray, w, h, horizontal=False, y_min=y0, y_max=y1)
  x_seq, x_err, x_hits = _find_even_grid_lines(cands_x, 25, max(14.0, w * 0.022), w * 0.048)
  if not x_seq or x_hits < 22 or x_err > 28.0:
    return None

  if (x_seq[-1] - x_seq[0]) < w * 0.62:
    return None

  slots_map = {}
  no_outage = []
  clean_light_cells = 0

  for qi, q in enumerate(ALL_QUEUES):
    r0 = min(h - 1, y_seq[qi] + 3)
    r1 = max(r0 + 1, y_seq[qi + 1] - 3)
    ch = r1 - r0
    q_off = []

    for hr in range(24):
      c0 = min(w - 1, x_seq[hr] + 3)
      c1 = max(c0 + 1, x_seq[hr + 1] - 3)
      cw = c1 - c0
      n_pix = 0
      n_dark = 0
      n_light = 0
      n_yellow = 0
      yellow_y_sum = 0

      sw = max(3, int(cw * 0.28))
      l_bg_sum = 0
      l_bg_cnt = 0
      r_bg_sum = 0
      r_bg_cnt = 0

      for y in range(r0, r1):
        rb = y * w * 3
        dy = y - r0
        for x in range(c0, c1):
          p = rb + x * 3
          r, g, b = rgb[p], rgb[p + 1], rgb[p + 2]
          n_pix += 1
          is_d = r < 115 and g < 115 and b < 115
          is_y = r > 185 and g > 155 and b < 125
          if is_d:
            n_dark += 1
          elif is_y:
            n_yellow += 1
            yellow_y_sum += dy
          else:
            lum = (r + g + b) // 3
            if lum > 175:
              n_light += 1
            dx = x - c0
            if dx < sw:
              l_bg_sum += lum
              l_bg_cnt += 1
            elif dx >= cw - sw:
              r_bg_sum += lum
              r_bg_cnt += 1

      if n_pix == 0:
        continue
      if (n_light + n_dark + n_yellow) / float(n_pix) > 0.72:
        clean_light_cells += 1

      dark_frac = n_dark / float(n_pix)
      if dark_frac < 0.025:
        continue
      if dark_frac > 0.55:
        return None

      if n_yellow < 6:
        q_off.extend([hr * 2, hr * 2 + 1])
      else:
        l_lum = (l_bg_sum / float(l_bg_cnt)) if l_bg_cnt > 0 else 255.0
        r_lum = (r_bg_sum / float(r_bg_cnt)) if r_bg_cnt > 0 else 255.0
        if abs(l_lum - r_lum) >= 6.0:
          q_off.append(hr * 2 if l_lum < r_lum else hr * 2 + 1)
        else:
          mean_y = yellow_y_sum / float(n_yellow)
          q_off.append(hr * 2 if mean_y > (ch / 2.0) else hr * 2 + 1)

    slots_map[q] = q_off
    if not q_off:
      no_outage.append(q)

  if clean_light_cells < 240:
    return None

  est_row_h = (y1 - y0) / 12.0
  # Ищем верхнюю границу таблицы (над строкой «00-01 .. 23-24»), чтобы в шапку попал только заголовок с датой
  top_border_cands = [cy for cy in cands_y if (y0 - est_row_h * 2.4) <= cy <= (y0 - est_row_h * 0.9)]
  if top_border_cands:
    header_cut = max(32, top_border_cands[-1] - 1)
  else:
    header_cut = max(36, int(y0 - est_row_h * 1.35))
  orig_cut = int(round(header_cut / scale_ratio))
  return {
      "slots": slots_map,
      "no_outage": no_outage,
      "kind": "light_grid",
      "y_top": orig_cut,
      "header_bytes": _crop_header_for_ocr(orig_im, orig_cut, invert_dark=False),
  }


def _extract_primary_dates_ignoring_meta(text):
  """Извлекает даты из текста/шапки, по возможности игнорируя строки вида «Оновлено 15.12 22:00»."""
  if not text:
    return []
  primary_lines = []
  all_lines = []
  for ln in text.splitlines():
    s = ln.strip()
    if not s:
      continue
    all_lines.append(s)
    if not HEADER_META_LINE_RE.search(normalize_hashtags_for_matching(s)):
      primary_lines.append(s)

  if primary_lines:
    part = "\n".join(primary_lines)
    dates = _extract_dates_from_text_part(part, normalize_hashtags_for_matching(part))
    if dates:
      return dates

  full_part = "\n".join(all_lines)
  return _extract_dates_from_text_part(full_part, normalize_hashtags_for_matching(full_part))


def resolve_image_schedule_day(post_text, post_dt, now_dt, header_bytes=b"", header_ocr_text=None):
  """Определяет целевой день для картинки с графиком: 'today', 'tomorrow' или 'ignore'.
  Порядок: 1) подпись поста -> 2) OCR только верхней шапки картинки -> 3) защитный фильтр по времени.
  """
  today_date = now_dt.date()
  tomorrow_date = today_date + timedelta(days=1)
  yesterday_date = today_date - timedelta(days=1)
  today_dm = (today_date.day, today_date.month)
  tomorrow_dm = (tomorrow_date.day, tomorrow_date.month)

  age_hours = None
  if post_dt is not None:
    age_hours = (now_dt - post_dt).total_seconds() / 3600.0
    if age_hours > 20 or age_hours < -2:
      return "ignore"
    if post_dt.date() < yesterday_date:
      return "ignore"

  is_post_yesterday = post_dt is not None and post_dt.date() == yesterday_date
  if is_post_yesterday and age_hours is not None and age_hours > 15:
    return "ignore"

  # 1. Быстрая проверка по тексту поста
  head = "\n".join((post_text or "").splitlines()[:8])
  norm_head = normalize_hashtags_for_matching(head)
  text_dates = _extract_primary_dates_ignoring_meta(head)
  has_tom_word = bool(TOMORROW_HEADER_RE.search(norm_head))
  has_today_word = bool(TODAY_WORD_RE.search(norm_head))

  if not is_post_yesterday:
    if tomorrow_dm in text_dates:
      return "tomorrow"
    if today_dm in text_dates:
      return "today"
    if text_dates:
      return "ignore"
    if has_tom_word and not has_today_word:
      return "tomorrow"
    if has_today_word and not has_tom_word:
      return "today"
  else:
    if today_dm in text_dates:
      return "today"
    if text_dates:
      return "ignore"
    if has_tom_word:
      return "today"

  # 2. OCR только верхней шапки картинки (подвал «Обновлено вчера» отрезан)
  hdr_txt = header_ocr_text
  if hdr_txt is None and header_bytes:
    hdr_txt = run_tesseract(header_bytes, psm="6")
  if hdr_txt:
    norm_hdr = normalize_hashtags_for_matching(hdr_txt)
    hdr_dates = _extract_primary_dates_ignoring_meta(hdr_txt)
    # Если в шапке всё же попали обе даты (прогноз на завтра + дата обновления сегодня), прогноз всегда позже
    if tomorrow_dm in hdr_dates:
      return "tomorrow" if not is_post_yesterday else "ignore"
    if today_dm in hdr_dates:
      return "today"
    if hdr_dates:
      return "ignore"
    if TOMORROW_HEADER_RE.search(norm_hdr):
      return "today" if is_post_yesterday else "tomorrow"

  # 3. Защита: вечерняя картинка без распознанной даты (после 18:00) не должна перезаписывать «сегодня»
  if is_post_yesterday:
    return "ignore"
  if post_dt is not None and post_dt.hour >= 18:
    return "ignore"
  return "today"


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
    return dt.astimezone(KYIV_TZ)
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
  for block in msg_blocks[-60:]:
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
    for tag_m in re.finditer(
        r'<a\b[^>]*class="[^"]*tgme_widget_message_(?:photo_wrap|grouped_layer)[^"]*"[^>]*>',
        block,
        flags=re.I,
    ):
      tag_str = tag_m.group(0)
      url_m = re.search(r"background-image:\s*url\([\x27\x22]?([^\x27\x22\)]+)[\x27\x22\)]?", tag_str, flags=re.I)
      if url_m:
        u = html_lib.unescape(url_m.group(1)).strip().strip("\x27\x22").strip()
        if u and u not in img_urls:
          img_urls.append(u)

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


def time_range_to_slots(sh, sm, eh, em):
  """Переводит интервал HH:MM - HH:MM в точные 30-минутные слоты (0..47) без округления до часа."""
  if not (0 <= sh <= 24 and 0 <= sm < 60 and 0 <= eh <= 24 and 0 <= em < 60):
    return []
  start_min = sh * 60 + sm
  if (eh == 0 and em == 0) or (eh == 24 and em == 0):
    end_min = 1440
  else:
    end_min = eh * 60 + em
  start_slot = (start_min + 15) // 30
  end_slot = (end_min + 15) // 30
  if end_slot <= start_slot:
    return []
  return list(range(max(0, start_slot), min(48, end_slot)))


def parse_alerts_queue_page(raw_html):
  clean = normalize_hashtags_for_matching(html_to_clean_text(raw_html))
  off_slots = set()
  has_explicit_schedule = False

  for m in HOUR_SLOT_RE.finditer(clean):
    sh, sm, eh, em = map(int, m.groups()[:4])
    ctx = m.group(0).lower()
    if any(k in ctx for k in ("відключ", "вимкн", "немає", "отключ", "выкл")):
      has_explicit_schedule = True
      if not any(k in ctx for k in ("без відключ", "можлив", "сіра", "может")):
        for s in time_range_to_slots(sh, sm, eh, em):
          off_slots.add(s)
    elif any(k in ctx for k in ("без відключ", "світло є", "ввімкн", "норма")):
      has_explicit_schedule = True

  if has_explicit_schedule:
    return True, sorted(off_slots)
  if NO_OUTAGE_RE.search(clean):
    return True, []
  return False, []


def extract_intervals_and_no_outage(clean_text):
  found_slots = defaultdict(set)
  explicit_no_outage = defaultdict(int)
  norm_text = normalize_hashtags_for_matching(clean_text)
  is_fresh_update = bool(UPDATE_HEADER_RE.search(norm_text))

  listed_outage_queues = set()
  for line in norm_text.splitlines():
    line_s = line.strip()
    if not line_s:
      continue
    if re.search(r"(?:черг[аи]|очеред[ьи])\s+без\s+(?:відключ|отключ)", line_s, re.I):
      for q in re.findall(r"[1-6]\.[12]", line_s):
        explicit_no_outage[q] += 3 if is_fresh_update else 2
    elif re.match(r"^(?:черги\s+з\s+відключ\w*|очереди\s+с\s+отключ\w*)\s*:", line_s, re.I):
      listed_outage_queues.update(re.findall(r"[1-6]\.[12]", line_s))

  active_block_queues = []
  for line in norm_text.splitlines():
    line_s = line.strip()
    if not line_s:
      active_block_queues = []
      continue
    if re.match(r"^(?:черги\s+з\s+відключ|очереди\s+с\s+отключ|зміни\s+для\s+черг|оновлено\s+графік|обновлен\w*\s+график)", line_s, re.I):
      active_block_queues = []
      continue

    q_match = QUEUE_LIST_RE.search(line_s)
    if q_match:
      q_list = re.findall(r"[1-6]\.[12]", q_match.group(1))
      if not q_list:
        continue
      tail = re.sub(r"\(\s*\d+(?:[\.,]\d+)?\s*(?:год|час)\w*\s*\)", " ", line_s[q_match.end() :], flags=re.I)
      times_in_line = list(TIME_RANGE_RE.finditer(tail))
      if times_in_line:
        active_block_queues = []
        for tm in times_in_line:
          sh, sm, eh, em = map(int, tm.groups())
          ctx = tail[max(0, tm.start() - 25) : min(len(tail), tm.end() + 25)].lower()
          if "без відключ" in ctx or "без отключ" in ctx:
            continue
          for s in time_range_to_slots(sh, sm, eh, em):
            for q in q_list:
              found_slots[q].add(s)
      elif NO_OUTAGE_RE.search(tail):
        active_block_queues = []
        for q in q_list:
          explicit_no_outage[q] += 3 if is_fresh_update else 2
      elif len(tail.strip(" :—–-•")) <= 18:
        # Заголовок блока очереди без времени в этой строке (время идёт списком на следующих строках)
        active_block_queues = q_list
    elif active_block_queues:
      cleaned_bullet = re.sub(r"\(\s*\d+(?:[\.,]\d+)?\s*(?:год|час)\w*\s*\)", " ", line_s, flags=re.I)
      times_in_bullet = list(TIME_RANGE_RE.finditer(cleaned_bullet))
      if times_in_bullet:
        for tm in times_in_bullet:
          sh, sm, eh, em = map(int, tm.groups())
          ctx = cleaned_bullet[max(0, tm.start() - 25) : min(len(cleaned_bullet), tm.end() + 25)].lower()
          if "без відключ" in ctx or "без отключ" in ctx:
            continue
          for s in time_range_to_slots(sh, sm, eh, em):
            for q in active_block_queues:
              found_slots[q].add(s)
      elif NO_OUTAGE_RE.search(cleaned_bullet):
        for q in active_block_queues:
          explicit_no_outage[q] += 3 if is_fresh_update else 2
        active_block_queues = []
      else:
        active_block_queues = []

  if not found_slots and not explicit_no_outage:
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
          for s in time_range_to_slots(sh, sm, eh, em):
            for q in q_list:
              found_slots[q].add(s)
      elif NO_OUTAGE_RE.search(window):
        for q in q_list:
          explicit_no_outage[q] += 2

  if listed_outage_queues and found_slots:
    matched_listed = sum(1 for q in listed_outage_queues if found_slots.get(q))
    if matched_listed >= max(1, (len(listed_outage_queues) + 1) // 2):
      for q in ALL_QUEUES:
        if q not in listed_outage_queues and not found_slots.get(q):
          explicit_no_outage[q] = max(explicit_no_outage[q], 3 if is_fresh_update else 2)

  return found_slots, explicit_no_outage


def fetch_tg_source_worker(src, tag, now_dt):
  name = src["name"]
  url = src["url"]
  is_backup = str(tag).upper() == "BACKUP"
  local_notices = []
  local_emergency = {"active": False, "ts": 0.0, "text": "", "time": "", "source": ""}
  local_global_cancel_ts = 0.0
  try:
    raw_html = fetch_url_text(url, referer="https://t.me/", timeout=9, retries=2, retry_delay=0.4)
    entries = extract_tg_entries(raw_html)

    pretty_src = name.replace("backup_tg_", "").replace("tg_", "")
    for e in entries[-25:]:
      collect_notice_from_entry(e, pretty_src, local_notices, now_dt)

    local_emergency = evaluate_emergency_status(entries, now_dt, local_emergency)
    local_global_cancel_ts = detect_global_today_cancel(entries, now_dt)
    tomorrow_obs = extract_tomorrow_obs_from_entries(entries, now_dt, source_name=name, is_secondary=is_backup)

    recent_candidates = []
    img_photo_candidates = []
    for e in entries[-55:]:
      e_dt = e.get("dt")
      if e_dt is not None:
        age_h = (now_dt - e_dt).total_seconds() / 3600.0
        if age_h > 24 or age_h < -2:
          continue
      e_txt = e.get("text") or ""
      norm_t = normalize_hashtags_for_matching(e_txt)
      has_imgs = bool(e.get("images"))
      is_light_or_img = (
          bool(LIGHT_RE.search(norm_t))
          or bool(TOMORROW_HEADER_RE.search(norm_t))
          or has_imgs
      )
      if is_light_or_img:
        recent_candidates.append(e)
      if has_imgs and not OFFTOPIC_NOTICE_RE.search(norm_t):
        img_photo_candidates.append(e)

    # Ограничиваем число постов с картинками, чтобы парсер оставался быстрым
    today_text_entries = [
        e for e in recent_candidates
        if is_post_for_today(e["text"], now_dt, post_dt=e.get("dt"))
    ][-6:]
    img_only_candidates = [
        e for e in img_photo_candidates
        if e not in today_text_entries
    ][-8:]
    work_entries = []
    seen_entry_ids = set()
    for e in entries:
      if (e in today_text_entries or e in img_only_candidates) and id(e) not in seen_entry_ids:
        seen_entry_ids.add(id(e))
        work_entries.append(e)

    today_obs = {}
    text_snippets = []
    img_downloads = 0
    img_tables_parsed = 0
    img_urls_seen = 0
    img_issues = []

    for e in work_entries:
      e_dt = e.get("dt")
      e_ts = e_dt.timestamp() if e_dt is not None else 0.0
      e_text = e["text"]
      text_is_for_today = is_post_for_today(e_text, now_dt, post_dt=e_dt)

      e_slots, e_no_out = extract_intervals_and_no_outage(e_text)
      has_text_schedule = bool(e_slots or e_no_out)
      parsed_from_image = False
      is_full_table_image = False
      target_day = "today" if text_is_for_today else "ignore"

      if has_text_schedule:
        if text_is_for_today and e_text:
          text_snippets.append(e_text)
        if not text_is_for_today:
          # Текстовые прогнозы на завтра уже разобраны в extract_tomorrow_obs_from_entries
          continue
      elif e.get("images"):
        norm_caption = normalize_hashtags_for_matching(e_text)
        if text_is_for_today and norm_caption and GLOBAL_CANCEL_RE.search(norm_caption):
          for q in ALL_QUEUES:
            e_no_out[q] = max(e_no_out[q], 3)
          if e_text:
            text_snippets.append(e_text)
          if e_ts > local_global_cancel_ts:
            local_global_cancel_ts = e_ts
          continue
        img_urls_seen += len(e["images"])
        if img_downloads < 8:
          for img_url in e["images"][:1]:
            try:
              img_downloads += 1
              img_bytes = fetch_image_bytes(img_url)
              # 1) Быстрый и точный пиксельный парсер таблиц 12x24 (Pillow)
              table_res = parse_schedule_table_image(img_bytes)
              if table_res is not None:
                tbl_ok, tbl_reasons = is_schedule_slots_sane(table_res.get("slots"))
                if not tbl_ok:
                  img_issues.append("rejected_bad_img_table: " + "; ".join(tbl_reasons))
                  continue
                target_day = resolve_image_schedule_day(
                    e_text, e_dt, now_dt, header_bytes=table_res.get("header_bytes", b"")
                )
                if target_day == "ignore":
                  continue
                parsed_from_image = True
                is_full_table_image = True
                img_tables_parsed += 1
                for q, sls in (table_res.get("slots") or {}).items():
                  if sls:
                    e_slots[q].update(sls)
                for q in (table_res.get("no_outage") or []):
                  e_no_out[q] = max(e_no_out[q], 2)
                if target_day == "today" and e_text:
                  text_snippets.append(e_text)
              else:
                # 2) Запасной путь для нестандартных графиков/скриншотов: Gemini -> Tesseract
                post_fresh_enough = True
                if e_dt is not None:
                  age_h_img = (now_dt - e_dt).total_seconds() / 3600.0
                  post_fresh_enough = (-2.0 <= age_h_img <= 20.0)
                g_sls, g_no_out, g_day = (None, None, None)
                if post_fresh_enough:
                  g_sls, g_no_out, g_day = parse_image_with_gemini(
                      img_bytes, post_text=e_text, now_dt=now_dt, post_dt=e_dt
                  )
                if g_day == "ignore":
                  target_day = "ignore"
                  continue
                if g_sls is not None and (g_sls or g_no_out):
                  chosen_day = g_day or resolve_image_schedule_day(e_text, e_dt, now_dt)
                  if chosen_day == "ignore":
                    target_day = "ignore"
                    continue
                  parsed_from_image = True
                  target_day = chosen_day
                  for q, sls in g_sls.items():
                    e_slots[q].update(sls)
                  for q, w in (g_no_out or {}).items():
                    e_no_out[q] += w
                elif text_is_for_today and not is_backup:
                  ocr_txt = run_tesseract(img_bytes)
                  if ocr_txt:
                    text_snippets.append(ocr_txt)
                    ocr_s, ocr_no = extract_intervals_and_no_outage(ocr_txt)
                    if ocr_s or ocr_no:
                      parsed_from_image = True
                      target_day = "today"
                    for q, sls in ocr_s.items():
                      e_slots[q].update(sls)
                    for q, w in ocr_no.items():
                      e_no_out[q] += w
            except Exception as img_err:
              if len(img_issues) < 3:
                img_issues.append(f"img_err: {type(img_err).__name__}")
              continue

      origin = "image" if parsed_from_image else "text"

      if target_day == "tomorrow" and parsed_from_image:
        for q in ALL_QUEUES:
          sls = set(e_slots.get(q) or [])
          is_no_out = bool(not sls and e_no_out.get(q))
          if not sls and not is_no_out:
            continue
          prev = tomorrow_obs.get(q)
          if prev is None or e_ts >= prev["ts"]:
            tomorrow_obs[q] = {
                "source": name,
                "ts": e_ts,
                "slots": sls,
                "no_outage": is_no_out,
                "is_secondary": is_backup,
                "origin": origin,
            }
        continue

      if target_day != "today":
        continue

      # Внутри одного канала более свежий пост ЗАМЕНЯЕТ старый по каждой очереди (а не склеивает их),
      # при этом для текстовых обновлений аккуратно сохраняются утренние слоты до времени поста.
      post_cutoff = (e_dt.hour * 2 + (1 if e_dt.minute >= 30 else 0)) if (e_dt is not None and e_dt.date() == now_dt.date()) else 0

      for q in ALL_QUEUES:
        sls = set(e_slots.get(q) or [])
        is_no_out = bool(not sls and e_no_out.get(q))
        if not sls and not is_no_out:
          continue
        prev = today_obs.get(q)
        if prev is not None and e_ts > 0 and prev["ts"] > 0 and e_ts < prev["ts"]:
          continue
        final_sls = set(sls)
        if (
            prev is not None
            and not is_full_table_image
            and post_cutoff > 0
            and prev.get("slots")
            and not any(s < post_cutoff for s in final_sls)
        ):
          past_from_prev = {s for s in prev["slots"] if s < post_cutoff}
          if past_from_prev:
            final_sls |= past_from_prev
        today_obs[q] = {
            "source": name,
            "ts": e_ts,
            "slots": final_sls,
            "no_outage": bool(is_no_out and not final_sls),
            "is_secondary": is_backup,
            "origin": origin,
        }

    matched_q_count = len(today_obs)
    tomorrow_q_count = len(tomorrow_obs)
    return {
        "ok": True,
        "name": name,
        "tag": tag,
        "today_obs": today_obs,
        "tomorrow_obs": tomorrow_obs,
        "img_tables_parsed": img_tables_parsed,
        "img_urls_seen": img_urls_seen,
        "img_issues": img_issues,
        "matched_q_count": matched_q_count,
        "tomorrow_q_count": tomorrow_q_count,
        "sample": "\n".join(text_snippets)[:500] if name in ("tg_Sila_GO", "tg_xydessa") and text_snippets and (matched_q_count > 0 or tomorrow_q_count > 0 or img_tables_parsed > 0) else "",
        "notices": local_notices,
        "emergency": local_emergency,
        "global_cancel_ts": local_global_cancel_ts,
    }
  except Exception as e:
    return {
        "ok": False,
        "name": name,
        "tag": tag,
        "today_obs": {},
        "tomorrow_obs": {},
        "img_tables_parsed": 0,
        "img_urls_seen": 0,
        "img_issues": [],
        "matched_q_count": 0,
        "tomorrow_q_count": 0,
        "err": f"{type(e).__name__}: {e}",
        "err_short": f"err: {type(e).__name__}",
        "notices": local_notices,
        "emergency": local_emergency,
        "global_cancel_ts": local_global_cancel_ts,
    }

def fetch_notices_only_worker(src, now_dt):
  """Забирает только городские оповещения (вода, газ, транспорт, адресные ремонты), не касаясь графиков."""
  name = src["name"]
  url = src["url"]
  label = src.get("label") or name.replace("tg_", "")
  default_cat = src.get("default_category")
  only_odesa = bool(src.get("only_odesa"))
  only_emergency = bool(src.get("only_emergency"))
  bucket = []
  local_emergency = {"active": False, "ts": 0.0, "text": "", "time": "", "source": ""}
  try:
    raw_html = fetch_url_text(url, referer="https://t.me/", timeout=9, retries=2, retry_delay=0.4)
    entries = extract_tg_entries(raw_html)
    if only_emergency:
      filtered_em_entries = []
      for e in entries[-35:]:
        norm_t = normalize_hashtags_for_matching(e.get("text") or "")
        if only_odesa and not ODESA_REGION_RE.search(norm_t):
          continue
        if DTEK_POLITICS_NOISE_RE.search(norm_t):
          continue
        if not DTEK_EMERGENCY_ACTION_RE.search(norm_t):
          continue
        filtered_em_entries.append(e)
        collect_notice_from_entry(e, label, bucket, now_dt, default_category=default_cat)
      local_emergency = evaluate_emergency_status(filtered_em_entries, now_dt, local_emergency)
    else:
      for e in entries[-35:]:
        collect_notice_from_entry(e, label, bucket, now_dt, default_category=default_cat)
    return {"ok": True, "name": name, "notices": bucket, "emergency": local_emergency}
  except Exception as e:
    return {"ok": False, "name": name, "err": f"{type(e).__name__}: {e}", "err_short": f"err: {type(e).__name__}", "notices": []}


def fetch_alerts_single_queue(q, check_tomorrow=False):
  q_url = f"{ALERTS_BASE}/{q}"
  try:
    raw_html = fetch_url_text(q_url, referer=ALERTS_BASE, timeout=9, retries=3, retry_delay=0.7)
    ok, sls = parse_alerts_queue_page(raw_html)
    z_sls = []
    if ok and check_tomorrow:
      try:
        z_html = fetch_url_text(f"{q_url}/zavtra", referer=q_url, timeout=7, retries=1)
        z_ok, z_parsed = parse_alerts_queue_page(z_html)
        if z_ok and z_parsed:
          z_sls = z_parsed
      except Exception:
        pass
    return {"ok": ok, "q": q, "sls": sls, "z_sls": z_sls}
  except Exception as e:
    return {"ok": False, "q": q, "err": type(e).__name__}


def collect_alerts_energy_fast(source_reports, warnings, now_dt):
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
  with ThreadPoolExecutor(max_workers=4) as pool:
    futs = [pool.submit(fetch_alerts_single_queue, q, True) for q in ALL_QUEUES[1:]]
    for f in as_completed(futs):
      results.append(f.result())

  for res in results:
    q = res["q"]
    if res["ok"]:
      today_ok_count += 1
      if res["z_sls"]:
        tomorrow_any = True
        tomorrow_queues[q] = res["z_sls"]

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


def load_previous_same_day_slots(today_prefix, existing_data=None):
  prev = existing_data if isinstance(existing_data, dict) else load_existing_schedule()
  if not prev:
    return {}
  try:
    if not str(prev.get("updated_at", "")).startswith(today_prefix):
      return {}
    prev_30m = prev.get("queues_30m")
    if isinstance(prev_30m, dict):
      return prev_30m
    prev_queues = prev.get("queues")
    if isinstance(prev_queues, dict):
      return {q: hours_to_slots(hrs) for q, hrs in prev_queues.items() if isinstance(hrs, list)}
    return {}
  except Exception:
    return {}


CONSENSUS_FRESHNESS_WINDOW_SEC = 45 * 60  # 45 хв — вікно свіжості між каналами
CONSENSUS_NEW_WAVE_GAP_SEC = 25 * 60      # 25 хв — поріг нової хвилі оновлення при розбіжності 2 джерел


def resolve_consensus_for_queue(
    obs_list,
    freshness_window_sec=CONSENSUS_FRESHNESS_WINDOW_SEC,
    new_wave_gap_sec=CONSENSUS_NEW_WAVE_GAP_SEC,
):
  """Честное голосование между каналами (1 канал = 1 голос) с окном свежести.
  Возвращает (confirmed_slots, single_hints, explicit_no_outage, active_sources_count).
  """
  if not obs_list:
    return [], [], False, 0

  # Не более 1 голоса от каждого источника (берём самый свежий)
  by_source = {}
  for o in obs_list:
    src_name = o.get("source") or ""
    prev = by_source.get(src_name)
    if prev is None or (o.get("ts") or 0.0) >= (prev.get("ts") or 0.0):
      by_source[src_name] = o
  deduped = list(by_source.values())

  # Фильтр свежести: отбрасываем посты старше самого свежего более чем на freshness_window_sec.
  # Источники без метки времени (например alerts.energy) присоединяются к свежей группе как 1 голос,
  # не вытесняя телеграм-каналы.
  timed = [o for o in deduped if (o.get("ts") or 0.0) > 0.0]
  if timed:
    max_ts = max(o["ts"] for o in timed)
    active = [
        o for o in deduped
        if (o.get("ts") or 0.0) <= 0.0 or o["ts"] >= (max_ts - freshness_window_sec)
    ]
  else:
    active = deduped

  n = len(active)
  if n == 0:
    return [], [], False, 0

  if n == 1:
    o = active[0]
    sls = sorted({s for s in (o.get("slots") or []) if isinstance(s, int) and 0 <= s < 48})
    return sls, [], bool(o.get("no_outage") and not sls), 1

  slot_counts = defaultdict(int)
  no_outage_count = 0
  for o in active:
    clean = {s for s in (o.get("slots") or []) if isinstance(s, int) and 0 <= s < 48}
    if o.get("no_outage") and not clean:
      no_outage_count += 1
    for s in clean:
      slot_counts[s] += 1

  single_hints = sorted(s for s, cnt in slot_counts.items() if cnt == 1)

  # Ровно 2 свежих источника
  if n == 2:
    a, b = active[0], active[1]
    sls_a = sorted({s for s in (a.get("slots") or []) if isinstance(s, int) and 0 <= s < 48})
    sls_b = sorted({s for s in (b.get("slots") or []) if isinstance(s, int) and 0 <= s < 48})
    if sls_a == sls_b:
      return sls_a, [], bool(no_outage_count == 2 and not sls_a), 2

    # Если один источник основной, а второй вспомогательный (backup / alerts.energy без времени) — приоритет у основного
    if bool(a.get("is_secondary")) != bool(b.get("is_secondary")):
      prim = a if not a.get("is_secondary") else b
      prim_sls = sorted({s for s in (prim.get("slots") or []) if isinstance(s, int) and 0 <= s < 48})
      return prim_sls, single_hints, bool(prim.get("no_outage") and not prim_sls), 2

    # Если разница между 2 основными каналами >= 25 мин — более свежий уже получил новую волну ДТЕК
    ta = a.get("ts") or 0.0
    tb = b.get("ts") or 0.0
    if ta > 0.0 and tb > 0.0 and abs(ta - tb) >= new_wave_gap_sec:
      newer = a if ta >= tb else b
      newer_sls = sorted({s for s in (newer.get("slots") or []) if isinstance(s, int) and 0 <= s < 48})
      return newer_sls, single_hints, bool(newer.get("no_outage") and not newer_sls), 2

    # Иначе оба поста из одной волны (< 25 мин) — берём пересечение, где совпали оба канала
    agreed = sorted(s for s, cnt in slot_counts.items() if cnt >= 2)
    if agreed:
      return agreed, single_hints, False, 2

    # Полное расхождение (например один канал «без відключень», другой со слотами) — берём более свежий
    newer = a if ta >= tb else b
    newer_sls = sorted({s for s in (newer.get("slots") or []) if isinstance(s, int) and 0 <= s < 48})
    return newer_sls, single_hints, bool(newer.get("no_outage") and not newer_sls), 2

  # 3 и более свежих источников: строгое большинство (>= (n // 2) + 1)
  majority = (n // 2) + 1
  if no_outage_count >= majority:
    return [], single_hints, True, n

  confirmed = sorted(s for s, cnt in slot_counts.items() if cnt >= majority)
  if confirmed:
    return confirmed, single_hints, False, n

  # На случай чётного количества (например 2 против 2 из 4 источников)
  if n >= 4:
    half_agreed = sorted(s for s, cnt in slot_counts.items() if cnt >= 2)
    if half_agreed:
      return half_agreed, single_hints, False, n

  if no_outage_count >= 2:
    return [], single_hints, True, n

  # Крайний случай полного 3-стороннего расхождения без пересечений — берём самый свежий основной источник
  active_sorted = sorted(
      active,
      key=lambda o: (0 if not o.get("is_secondary") else 1, -(o.get("ts") or 0.0)),
  )
  best_o = active_sorted[0]
  best_sls = sorted({s for s in (best_o.get("slots") or []) if isinstance(s, int) and 0 <= s < 48})
  return best_sls, single_hints, bool(best_o.get("no_outage") and not best_sls), n


def apply_tg_worker_result(
    res,
    today_obs_by_q,
    tomorrow_obs_by_q,
    source_reports,
    samples,
    warnings,
    notices_bucket,
    emergency_state,
    global_cancel_state=None,
):
  name = res["name"]
  notices_bucket.extend(res.get("notices") or [])

  em = res.get("emergency") or {}
  if em.get("ts", 0.0) > emergency_state.get("ts", 0.0):
    emergency_state.clear()
    emergency_state.update(em)
  gc_ts = float(res.get("global_cancel_ts") or 0.0)
  if isinstance(global_cancel_state, dict) and gc_ts > float(global_cancel_state.get("ts") or 0.0):
    global_cancel_state["ts"] = gc_ts

  if not res["ok"]:
    source_reports[name] = res["err_short"]
    warnings.append(f"{name}: {res['err_short']} ({res['err']})")
    return 0

  today_obs = res.get("today_obs") or {}
  tomorrow_obs = res.get("tomorrow_obs") or {}
  matched_q_count = len(today_obs)
  tom_q_count = len(tomorrow_obs)
  img_cnt = int(res.get("img_tables_parsed") or 0)

  if res.get("sample"):
    clean_s = sanitize_sample_text(res["sample"])
    if clean_s:
      samples[name] = clean_s

  imgs_seen = int(res.get("img_urls_seen") or 0)
  source_reports[name] = f"ok (today_q: {matched_q_count}, tom_q: {tom_q_count}, img_tables: {img_cnt}/{imgs_seen})"
  if matched_q_count == 0 and tom_q_count == 0 and name != "tg_xydessa_live":
    notes_diag = []
    if imgs_seen > 0 and img_cnt == 0:
      notes_diag.append(f"imgs={imgs_seen}, tables=0")
    elif imgs_seen == 0:
      notes_diag.append("imgs=0")
    notes_diag.extend((res.get("img_issues") or [])[:2])
    extra_note = f" ({', '.join(notes_diag)})" if notes_diag else ""
    warnings.append(f"{name}: источник ответил, но очереди/интервалы не распознаны{extra_note}")

  for q, obs in today_obs.items():
    if q in ALL_QUEUES:
      today_obs_by_q[q].append(obs)
  for q, obs in tomorrow_obs.items():
    if q in ALL_QUEUES:
      tomorrow_obs_by_q[q].append(obs)

  return matched_q_count

FIREBASE_DB_URL = "https://odesa-svitlo-default-rtdb.europe-west1.firebasedatabase.app"


def slot_to_hm(slot):
  clamped = max(0, min(48, int(slot)))
  return f"{clamped // 2:02d}:{(clamped % 2) * 30:02d}"


def slots_to_summary_str(slots):
  if not slots:
    return "без відключень"
  arr = [0] * 48
  for s in slots:
    if isinstance(s, int) and 0 <= s < 48:
      arr[s] = 1
  ranges = []
  st = None
  for s in range(49):
    if s < 48 and arr[s] == 1 and st is None:
      st = s
    elif (s == 48 or arr[s] != 1) and st is not None:
      ranges.append(f"{slot_to_hm(st)}–{slot_to_hm(s)}")
      st = None
  return ", ".join(ranges) if ranges else "без відключень"


def _slots_hash(slots):
  raw = ",".join(str(s) for s in sorted(slots or []))
  return hashlib.md5(raw.encode("utf-8")).hexdigest()[:10]


def send_fcm_push_notifications(
    now_dt,
    today_prefix,
    tomorrow_prefix,
    confirmed_slots,
    tomorrow_slots,
    prev_today_norm,
    prev_tom_norm,
    prev_changed_at,
    emergency_state,
    existing_data,
):
  sa_raw = os.environ.get("FIREBASE_SERVICE_ACCOUNT", "").strip()
  if not sa_raw:
    log_msg("INFO", "FCM push: FIREBASE_SERVICE_ACCOUNT not set, skipping")
    return

  try:
    import firebase_admin
    from firebase_admin import credentials, db, messaging
  except ImportError:
    log_msg("WARN", "FCM push: firebase-admin is not installed, skipping")
    return

  try:
    sa_info = json.loads(sa_raw)
    if not firebase_admin._apps:
      cred = credentials.Certificate(sa_info)
      firebase_admin.initialize_app(cred, {"databaseURL": FIREBASE_DB_URL})

    subs_ref = db.reference("push_subs")
    subs = subs_ref.get()
    if not isinstance(subs, dict) or not subs:
      log_msg("INFO", "FCM push: no active subscribers")
      return

    state_root_ref = db.reference("push_state")
    state_all = state_root_ref.get()
    if not isinstance(state_all, dict):
      state_all = {}

    # Prune state days older than 2 days
    keep_dates = {
        today_prefix,
        tomorrow_prefix,
        (now_dt.date() - timedelta(days=1)).strftime("%Y-%m-%d"),
    }
    pruned = False
    for k in list(state_all.keys()):
      if k not in keep_dates:
        del state_all[k]
        pruned = True

    day_state = state_all.get(today_prefix)
    if not isinstance(day_state, dict):
      day_state = {}
    state_dirty = pruned

    prev_em_active = bool((existing_data.get("emergency") or {}).get("active")) if isinstance(existing_data, dict) else False
    cur_em_active = bool(emergency_state.get("active"))
    em_time = emergency_state.get("time", "") or now_dt.strftime("%H:%M")

    now_total_min = now_dt.hour * 60 + now_dt.minute
    cur_slot = now_dt.hour * 2 + (1 if now_dt.minute >= 30 else 0)

    sent_count = 0
    removed_count = 0

    def _dispatch(sub_id, token, title, body, tag):
      nonlocal sent_count, removed_count
      msg = messaging.Message(
          token=token,
          notification=messaging.Notification(title=title, body=body),
          data={"title": title, "body": body, "tag": tag, "url": "./"},
          webpush=messaging.WebpushConfig(
              notification=messaging.WebpushNotification(title=title, body=body, tag=tag)
          ),
      )
      try:
        messaging.send(msg)
        sent_count += 1
        return True
      except Exception as send_err:
        err_name = type(send_err).__name__
        err_str = str(send_err).lower()
        if (
            "unregistered" in err_name.lower()
            or "senderidmismatch" in err_name.lower()
            or "not found" in err_str
            or "requested entity was not found" in err_str
        ):
          try:
            subs_ref.child(sub_id).delete()
            removed_count += 1
          except Exception:
            pass
        else:
          log_msg("WARN", f"FCM send error ({sub_id}): {err_name}: {send_err}")
        return False

    for sub_id, sub in list(subs.items()):
      if not isinstance(sub, dict) or not sub.get("enabled", True):
        continue
      token = str(sub.get("token") or "").strip()
      q = str(sub.get("queue") or "").strip()
      if not token or q not in ALL_QUEUES:
        continue
      try:
        rem_mins = int(sub.get("remMinutes", 15))
      except Exception:
        rem_mins = 15
      rem_mins = max(5, min(60, rem_mins))

      # 1. Emergency outage started
      if cur_em_active and not prev_em_active:
        em_key = f"em_{sub_id}_{em_time.replace(':', '')}"
        if not day_state.get(em_key):
          em_body = emergency_state.get("text") or "Графіки тимчасово не діють."
          if _dispatch(sub_id, token, "🚨 ДТЕК Одеса • Екстрені відключення", em_body, "dtek-emergency"):
            day_state[em_key] = True
            state_dirty = True

      # 2. Today's schedule changed for this queue (compare only current & future slots)
      prev_same_day = bool(isinstance(existing_data, dict) and str(existing_data.get("updated_at", "")).startswith(today_prefix))
      prev_future_q = [s for s in (prev_today_norm.get(q) or []) if s >= cur_slot]
      new_future_q = [s for s in (confirmed_slots.get(q) or []) if s >= cur_slot]
      if prev_changed_at and prev_same_day and prev_future_q != new_future_q:
        chg_sig = _slots_hash(new_future_q)
        chg_key = f"chg_{sub_id}_{q.replace('.', '_')}_{chg_sig}"
        if not day_state.get(chg_key):
          summary = slots_to_summary_str(confirmed_slots.get(q))
          if _dispatch(
              sub_id,
              token,
              f"⚡ Графік змінився • Черга {q}",
              f"Сьогодні без світла: {summary}",
              f"dtek-chg-{q}",
          ):
            day_state[chg_key] = True
            state_dirty = True

      # 3. Tomorrow's schedule published or changed for this queue
      new_tom_q = tomorrow_slots.get(q) if isinstance(tomorrow_slots, dict) else None
      prev_tom_q = prev_tom_norm.get(q) if isinstance(prev_tom_norm, dict) else None
      if new_tom_q and new_tom_q != prev_tom_q:
        tom_sig = _slots_hash(new_tom_q)
        tom_key = f"tom_{sub_id}_{q.replace('.', '_')}_{tom_sig}"
        if not day_state.get(tom_key):
          tom_summary = slots_to_summary_str(new_tom_q)
          if _dispatch(
              sub_id,
              token,
              f"📅 Графік на завтра • Черга {q}",
              f"Завтра без світла: {tom_summary}",
              f"dtek-tom-{q}",
          ):
            day_state[tom_key] = True
            state_dirty = True

      # 4. Upcoming outage / power restore reminder
      q_states = [0] * 48
      for s in confirmed_slots.get(q, []):
        if isinstance(s, int) and 0 <= s < 48:
          q_states[s] = 1
      cur_st = q_states[cur_slot]
      next_slot = None
      next_st = cur_st
      for s in range(cur_slot + 1, 48):
        if q_states[s] != cur_st:
          next_slot = s
          next_st = q_states[s]
          break

      if next_slot is not None:
        mins_left = next_slot * 30 - now_total_min
        if 0 < mins_left <= rem_mins + 3:
          rem_key = f"rem_{sub_id}_{q.replace('.', '_')}_{next_slot}_{next_st}"
          if not day_state.get(rem_key):
            target_hm = slot_to_hm(next_slot)
            if next_st == 1:
              body_txt = f"Через ~{mins_left} хв планове відключення світла (о {target_hm})."
            else:
              body_txt = f"Через ~{mins_left} хв (о {target_hm}) за графіком мають дати світло."
            if _dispatch(
                sub_id,
                token,
                f"⚡ ДТЕК Одеса • Черга {q}",
                body_txt,
                f"dtek-rem-{q}-{next_slot}",
            ):
              day_state[rem_key] = True
              state_dirty = True

    if state_dirty:
      state_all[today_prefix] = day_state
      state_root_ref.set(state_all)

    log_msg("INFO", f"FCM push: subs={len(subs)}, sent={sent_count}, removed={removed_count}")
  except Exception as e:
    log_msg("WARN", f"FCM push error: {type(e).__name__}: {e}")



OUTAGE_DATA_UA_ODESA_URL = "https://raw.githubusercontent.com/uapowerguardkit/outage-data-ua/main/data/odesa.json"


def _outage_data_ua_day_to_slots(day_map):
  """Конвертирует объект суток из outage-data-ua (GPV1.1..GPV6.2, часы '1'..'24') в 30-мин слоты 0..47."""
  res = {}
  no_out = []
  if not isinstance(day_map, dict):
    return res, no_out
  for q in ALL_QUEUES:
    q_obj = day_map.get(f"GPV{q}")
    if not isinstance(q_obj, dict):
      continue
    off = []
    for hr_i in range(1, 25):
      st = str(q_obj.get(str(hr_i), "")).strip().lower()
      h0 = hr_i - 1
      if st in ("no", "off"):
        off.extend([h0 * 2, h0 * 2 + 1])
      elif st == "first":
        off.append(h0 * 2)
      elif st == "second":
        off.append(h0 * 2 + 1)
    if off:
      res[q] = sorted(set(off))
    else:
      res[q] = []
      no_out.append(q)
  return res, no_out


def fetch_outage_data_ua_odesa(now_dt):
  """Получает готовый JSON официального графика ДТЕК Одесса из uapowerguardkit/outage-data-ua."""
  try:
    raw = fetch_url_text(OUTAGE_DATA_UA_ODESA_URL, timeout=10, retries=2, retry_delay=0.5)
    data = json.loads(raw)
    if not isinstance(data, dict):
      return {"ok": False, "err": "bad_json_root"}
    fact = data.get("fact") or {}
    fact_data = fact.get("data") or {}
    if not isinstance(fact_data, dict) or not fact_data:
      return {"ok": False, "err": "empty_fact_data"}
    upd_raw = str(fact.get("update") or "").strip()
    if upd_raw:
      try:
        upd_dt = datetime.strptime(upd_raw, "%d.%m.%Y %H:%M").replace(tzinfo=KYIV_TZ)
        if (now_dt - upd_dt).total_seconds() > 36 * 3600:
          return {"ok": False, "err": f"stale_fact_update:{upd_raw}"}
      except Exception:
        pass

    today_date = now_dt.date()
    tom_date = today_date + timedelta(days=1)
    today_obs = {}
    tomorrow_obs = {}
    ts_now = now_dt.timestamp()

    for ts_key, day_map in fact_data.items():
      try:
        d_obj = datetime.fromtimestamp(int(ts_key), tz=KYIV_TZ).date()
      except Exception:
        continue
      if d_obj == today_date:
        sls_map, _ = _outage_data_ua_day_to_slots(day_map)
        for q, sls in sls_map.items():
          today_obs[q] = {
              "source": "outage_data_ua_odesa",
              "ts": ts_now,
              "slots": set(sls),
              "no_outage": len(sls) == 0,
              "is_secondary": False,
              "origin": "json_mirror",
          }
      elif d_obj == tom_date:
        sls_map, _ = _outage_data_ua_day_to_slots(day_map)
        for q, sls in sls_map.items():
          if sls:
            tomorrow_obs[q] = {
                "source": "outage_data_ua_odesa",
                "ts": ts_now,
                "slots": set(sls),
                "no_outage": False,
                "is_secondary": False,
                "origin": "json_mirror",
            }
    return {
        "ok": True,
        "today_obs": today_obs,
        "tomorrow_obs": tomorrow_obs,
        "fact_update": str(fact.get("update") or ""),
    }
  except Exception as e:
    return {"ok": False, "err": f"{type(e).__name__}: {e}"}



SVITLOBOT_ODESA_BASE_URL = "https://raw.githubusercontent.com/Svitlobot-official/timetables/main/odesa"


def _svitlobot_day_to_slots(day_obj):
  """Конвертирует суточный объект Svitlobot в 30-минутные слоты (0..47)."""
  if not isinstance(day_obj, dict):
    return []
  slots = day_obj.get("slots_30m") or day_obj.get("slots")
  if isinstance(slots, list):
    return sorted({int(s) for s in slots if isinstance(s, (int, float)) and 0 <= int(s) < 48})
  hours_map = day_obj.get("hours") or day_obj.get("schedule")
  if isinstance(hours_map, dict):
    off = []
    for k, v in hours_map.items():
      try:
        hr = int(str(k).split("-")[0])
      except Exception:
        continue
      if not (0 <= hr < 24):
        continue
      st = str(v or "").strip().lower()
      if st in ("no", "off", "0", "outage", "red"):
        off.extend([hr * 2, hr * 2 + 1])
      elif st in ("first", "h1"):
        off.append(hr * 2)
      elif st in ("second", "h2"):
        off.append(hr * 2 + 1)
    return sorted(set(off))
  return []


def fetch_svitlobot_odesa(now_dt):
  """Забирает JSON-графики по очередям Одессы из Svitlobot-official/timetables (с проверкой даты)."""
  today_iso = now_dt.strftime("%Y-%m-%d")
  tom_iso = (now_dt.date() + timedelta(days=1)).strftime("%Y-%m-%d")
  ts_now = now_dt.timestamp()
  today_obs = {}
  tomorrow_obs = {}
  ok_queues = 0

  def _fetch_q(q):
    url = f"{SVITLOBOT_ODESA_BASE_URL}/{q}.json"
    try:
      raw = fetch_url_text(url, timeout=7, retries=1)
      data = json.loads(raw)
      if not isinstance(data, dict):
        return q, None
      return q, data
    except Exception:
      return q, None

  with ThreadPoolExecutor(max_workers=6) as pool:
    futs = [pool.submit(_fetch_q, q) for q in ALL_QUEUES]
    for fut in as_completed(futs):
      q, data = fut.result()
      if not data:
        continue
      ok_queues += 1
      days_obj = data.get("days") if isinstance(data.get("days"), dict) else data
      t_day = days_obj.get(today_iso) if isinstance(days_obj, dict) else None
      if isinstance(t_day, dict):
        t_sls = _svitlobot_day_to_slots(t_day)
        is_no_out = bool(t_day.get("no_outage") or t_day.get("status") == "no_outage")
        if t_sls or is_no_out:
          today_obs[q] = {
              "source": "svitlobot_odesa",
              "ts": ts_now,
              "slots": set(t_sls),
              "no_outage": bool(is_no_out and not t_sls),
              "is_secondary": False,
              "origin": "svitlobot_json",
          }
      m_day = days_obj.get(tom_iso) if isinstance(days_obj, dict) else None
      if isinstance(m_day, dict):
        m_sls = _svitlobot_day_to_slots(m_day)
        if m_sls:
          tomorrow_obs[q] = {
              "source": "svitlobot_odesa",
              "ts": ts_now,
              "slots": set(m_sls),
              "no_outage": False,
              "is_secondary": False,
              "origin": "svitlobot_json",
          }

  if ok_queues == 0:
    return {"ok": False, "err": "no_queue_files", "today_obs": {}, "tomorrow_obs": {}, "ok_queues": 0}
  return {"ok": True, "today_obs": today_obs, "tomorrow_obs": tomorrow_obs, "ok_queues": ok_queues}



ODESSA_WEB_TABLE_URL = "https://odessa-svet-voda-gas.odessa.ua/odessa/electricity/"


def fetch_odessa_web_table_fallback(now_dt):
  """Резервный парсер справочной веб-таблицы по очередям 1.1..6.2 для Одессы."""
  try:
    raw_html = fetch_url_text(ODESSA_WEB_TABLE_URL, referer=ODESSA_WEB_TABLE_URL, timeout=9, retries=2, retry_delay=0.5)
    clean_text = normalize_hashtags_for_matching(html_to_clean_text(raw_html))
    ts_now = now_dt.timestamp()
    today_obs = {}
    lines = [ln.strip() for ln in clean_text.splitlines() if ln.strip()]

    for idx, line in enumerate(lines):
      q_match = re.search(r"\b([1-6]\.[12])\b", line)
      if not q_match:
        continue
      q = q_match.group(1)
      window = " ".join(lines[idx : min(len(lines), idx + 4)])
      slots = set()
      for tm in TIME_RANGE_RE.finditer(window):
        sh, sm, eh, em = map(int, tm.groups())
        for s in time_range_to_slots(sh, sm, eh, em):
          slots.add(s)
      if slots:
        today_obs[q] = {
            "source": "odessa_web_table",
            "ts": ts_now,
            "slots": slots,
            "no_outage": False,
            "is_secondary": True,
            "origin": "web_table_fallback",
        }
      elif NO_OUTAGE_RE.search(window):
        today_obs[q] = {
            "source": "odessa_web_table",
            "ts": ts_now,
            "slots": set(),
            "no_outage": True,
            "is_secondary": True,
            "origin": "web_table_fallback",
        }

    if not today_obs:
      return {"ok": False, "err": "no_queues_parsed", "today_obs": {}}
    return {"ok": True, "today_obs": today_obs}
  except Exception as e:
    return {"ok": False, "err": f"{type(e).__name__}: {e}", "today_obs": {}}



def drop_isolated_single_source_image_slots(raw_slots, obs_q, single_hint_bucket=None):
  """Отсекает одиночный 30-минутный артефакт (s без соседей s-1/s+1),
  только если очередь пришла из 1 источника-картинки и в сутках есть другой основной блок.
  Реальные 30-минутные слоты (на границе часа или подтверждённые >1 источником) не трогает.
  """
  if not raw_slots or not obs_q:
    return raw_slots
  if len(obs_q) != 1 or obs_q[0].get("origin") != "image":
    return raw_slots
  if len(raw_slots) < 3:
    return raw_slots

  sls_set = set(raw_slots)
  isolated = [s for s in raw_slots if (s - 1) not in sls_set and (s + 1) not in sls_set]
  if not isolated or len(isolated) == len(raw_slots):
    return raw_slots

  kept = [s for s in raw_slots if s not in isolated]
  if single_hint_bucket is not None:
    single_hint_bucket.extend(isolated)
  return kept


def run_consensus_parser():
  t0 = time.monotonic()
  reset_gemini_run_budget(max_calls=6)
  now_dt = get_kyiv_now()
  now_str = now_dt.isoformat(timespec="seconds")
  today_prefix = now_dt.strftime("%Y-%m-%d")
  tomorrow_prefix = (now_dt.date() + timedelta(days=1)).strftime("%Y-%m-%d")
  cur_hour = now_dt.hour

  existing_data = load_existing_schedule()
  prev_slots_map = load_previous_same_day_slots(today_prefix, existing_data=existing_data)
  if not prev_slots_map and existing_data.get("tomorrow_date") == today_prefix:
    prev_tom_30m = existing_data.get("tomorrow_queues_30m")
    if isinstance(prev_tom_30m, dict):
      prev_slots_map = {q: sls for q, sls in prev_tom_30m.items() if isinstance(sls, list)}
    else:
      prev_tom_q = existing_data.get("tomorrow_queues")
      if isinstance(prev_tom_q, dict):
        prev_slots_map = {q: hours_to_slots(hrs) for q, hrs in prev_tom_q.items() if isinstance(hrs, list)}

  today_obs_by_q = {q: [] for q in ALL_QUEUES}
  tomorrow_obs_by_q = {q: [] for q in ALL_QUEUES}
  source_reports = {}
  samples = {}
  warnings = []
  notices_bucket = []
  emergency_state = {"active": False, "ts": 0.0, "text": "", "time": "", "source": ""}
  global_cancel_state = {"ts": 0.0}
  total_matched = 0
  primary_today_sources = 0

  with ThreadPoolExecutor(max_workers=6) as pool:
    tg_futs = [pool.submit(fetch_tg_source_worker, src, "PRIMARY", now_dt) for src in TG_SOURCES]
    notice_futs = [pool.submit(fetch_notices_only_worker, nsrc, now_dt) for nsrc in NOTICES_TG_SOURCES]

    for f in as_completed(tg_futs):
      wres = f.result()
      m_cnt = apply_tg_worker_result(
          wres, today_obs_by_q, tomorrow_obs_by_q, source_reports, samples, warnings, notices_bucket, emergency_state, global_cancel_state
      )
      total_matched += m_cnt
      if m_cnt > 0:
        primary_today_sources += 1

    for f in as_completed(notice_futs):
      nres = f.result()
      notices_bucket.extend(nres.get("notices") or [])
      nem = nres.get("emergency") or {}
      if nem.get("ts", 0.0) > emergency_state.get("ts", 0.0):
        emergency_state.clear()
        emergency_state.update(nem)
      if nres["ok"]:
        source_reports[nres["name"]] = f"ok (notices: {len(nres['notices'])})"
      else:
        source_reports[nres["name"]] = nres["err_short"]
        warnings.append(f"{nres['name']}: {nres['err_short']} ({nres['err']})")

  alerts_tomorrow = collect_alerts_energy_fast(source_reports, warnings, now_dt)
  if total_matched == 0:
    # Резервный опрос alerts.energy для сегодня, если Telegram и JSON-зеркала вернули 0
    alerts_today_ok = 0
    for q in ALL_QUEUES:
      r = fetch_alerts_single_queue(q, check_tomorrow=False)
      if r.get("ok"):
        alerts_today_ok += 1
        if r.get("sls"):
          today_obs_by_q[q].append({
              "source": "alerts_energy_today",
              "ts": now_dt.timestamp(),
              "slots": set(r["sls"]),
              "no_outage": False,
              "is_secondary": True,
              "origin": "web_fallback",
          })
          total_matched += 1
    source_reports["alerts_energy_today"] = (
        f"ok ({alerts_today_ok}/{len(ALL_QUEUES)} queues, matched: {total_matched})"
        if alerts_today_ok > 0
        else "err: no_queues"
    )
  for q, sls in alerts_tomorrow.items():
    if q in ALL_QUEUES and sls:
      tomorrow_obs_by_q[q].append({
          "source": "alerts_energy",
          "ts": None,
          "slots": set(sls),
          "no_outage": False,
          "is_secondary": True,
          "origin": "web",
      })

  # Прямой опрос открытого JSON-зеркала ДТЕК Одесса (uapowerguardkit/outage-data-ua)
  od_mirror = fetch_outage_data_ua_odesa(now_dt)
  if od_mirror.get("ok"):
    od_t_obs = od_mirror.get("today_obs") or {}
    od_m_obs = od_mirror.get("tomorrow_obs") or {}
    source_reports["outage_data_ua_odesa"] = f"ok (today_q: {len(od_t_obs)}, tom_q: {len(od_m_obs)})"
    for q, obs in od_t_obs.items():
      if q in ALL_QUEUES:
        today_obs_by_q[q].append(obs)
    for q, obs in od_m_obs.items():
      if q in ALL_QUEUES:
        tomorrow_obs_by_q[q].append(obs)
    if od_t_obs:
      total_matched += len(od_t_obs)
      primary_today_sources += 1
  else:
    err_s = od_mirror.get("err", "err")
    source_reports["outage_data_ua_odesa"] = f"err: {err_s}"
    warnings.append(f"outage_data_ua_odesa: {err_s}")

  # Второй JSON-источник: Svitlobot-official/timetables (по очередям Одессы)
  sv_res = fetch_svitlobot_odesa(now_dt)
  if sv_res.get("ok"):
    sv_t_obs = sv_res.get("today_obs") or {}
    sv_m_obs = sv_res.get("tomorrow_obs") or {}
    source_reports["svitlobot_odesa"] = f"ok ({sv_res.get('ok_queues', 0)}/12 files, today_q: {len(sv_t_obs)}, tom_q: {len(sv_m_obs)})"
    for q, obs in sv_t_obs.items():
      if q in ALL_QUEUES:
        today_obs_by_q[q].append(obs)
    for q, obs in sv_m_obs.items():
      if q in ALL_QUEUES:
        tomorrow_obs_by_q[q].append(obs)
    if sv_t_obs:
      total_matched += len(sv_t_obs)
      primary_today_sources += 1
  else:
    sv_err = sv_res.get("err", "err")
    source_reports["svitlobot_odesa"] = f"err: {sv_err}"
    warnings.append(f"svitlobot_odesa: {sv_err}")

  recognized_queues_count = sum(1 for q in ALL_QUEUES if len(today_obs_by_q[q]) > 0)

  web_table_hints = {}
  if total_matched == 0:
    web_res = fetch_odessa_web_table_fallback(now_dt)
    if web_res.get("ok"):
      web_obs = web_res.get("today_obs") or {}
      source_reports["odessa_web_table"] = f"ok (reference_only, today_q: {len(web_obs)})"
      for q, obs in web_obs.items():
        if q in ALL_QUEUES:
          web_table_hints[q] = sorted(obs.get("slots") or [])
    else:
      w_err = web_res.get("err", "err")
      source_reports["odessa_web_table"] = f"err: {w_err}"
      warnings.append(f"odessa_web_table: {w_err}")

  # Если основных источников с графиком на сегодня меньше 2 (или мало очередей), подключаем резервные каналы для сверки
  if total_matched == 0 or recognized_queues_count < 6 or primary_today_sources < 2:
    with ThreadPoolExecutor(max_workers=4) as pool:
      b_futs = [pool.submit(fetch_tg_source_worker, bsrc, "BACKUP", now_dt) for bsrc in BACKUP_TG_SOURCES]
      for f in as_completed(b_futs):
        total_matched += apply_tg_worker_result(
            f.result(), today_obs_by_q, tomorrow_obs_by_q, source_reports, samples, warnings, notices_bucket, emergency_state, global_cancel_state
        )

  cur_slot = now_dt.hour * 2 + (1 if now_dt.minute >= 30 else 0)
  prev_is_same_day = str(existing_data.get("updated_at", "")).startswith(today_prefix)
  has_prev_same_day_schedule = prev_is_same_day and any(
      isinstance(prev_slots_map.get(q), list) and len(prev_slots_map.get(q)) > 0
      for q in ALL_QUEUES
  )

  confirmed_slots = {}
  single_slots = {}
  no_outage_confirmed = []

  for q in ALL_QUEUES:
    prev_sls = prev_slots_map.get(q)
    obs_q = today_obs_by_q.get(q) or []
    if obs_q:
      raw_new_sls, single, is_explicit_no_out, _ = resolve_consensus_for_queue(obs_q)
      raw_new_sls = drop_isolated_single_source_image_slots(raw_new_sls, obs_q, single_hint_bucket=single)
    elif isinstance(prev_sls, list):
      raw_new_sls = sorted({s for s in prev_sls if isinstance(s, int) and 0 <= s < 48})
      single = []
      is_explicit_no_out = False
    else:
      raw_new_sls = []
      single = []
      is_explicit_no_out = False

    merged_sls = merge_slots_preserving_past(
        prev_sls,
        raw_new_sls,
        cutoff_slot=cur_slot,
        preserve_past=has_prev_same_day_schedule,
    )
    if global_cancel_state.get("ts", 0.0) > 0.0 and prev_is_same_day and recognized_queues_count < 6:
      max_obs_ts = max((o.get("ts") or 0.0) for o in obs_q) if obs_q else 0.0
      if (total_matched == 0) or (global_cancel_state["ts"] >= max_obs_ts - 60):
        merged_sls = [s for s in merged_sls if s < cur_slot]
        if not merged_sls and q not in no_outage_confirmed:
          no_outage_confirmed.append(q)
    confirmed_slots[q] = merged_sls
    if not merged_sls and is_explicit_no_out:
      no_outage_confirmed.append(q)
    single_slots[q] = single

  existing_30m = existing_data.get("queues_30m") if isinstance(existing_data.get("queues_30m"), dict) else {}
  existing_queues = existing_data.get("queues") if isinstance(existing_data.get("queues"), dict) else {}
  has_existing_non_empty = any(
      (isinstance(existing_30m.get(q), list) and len(existing_30m.get(q)) > 0)
      or (isinstance(existing_queues.get(q), list) and len(existing_queues.get(q)) > 0)
      for q in ALL_QUEUES
  )
  all_computed_empty = all(len(confirmed_slots.get(q, [])) == 0 for q in ALL_QUEUES)

  sane_ok, sane_reasons = is_schedule_slots_sane(confirmed_slots)
  if not sane_ok and has_existing_non_empty:
    prev_candidate = {}
    for q in ALL_QUEUES:
      ex_sls = existing_30m.get(q)
      if isinstance(ex_sls, list):
        prev_candidate[q] = sorted({s for s in ex_sls if isinstance(s, int) and 0 <= s < 48})
      else:
        prev_candidate[q] = hours_to_slots(existing_queues.get(q, []))
    prev_sane_ok, _ = is_schedule_slots_sane(prev_candidate)
    if prev_sane_ok:
      guard_msg = "Предохранитель OCR: отклонён битый/инвертированный график (" + "; ".join(sane_reasons) + "), восстановлен предыдущий валидный schedule.json"
      warnings.append(guard_msg)
      log_msg("WARN", guard_msg)
      confirmed_slots = prev_candidate
      if isinstance(existing_data.get("no_outage_queues"), list):
        no_outage_confirmed = existing_data["no_outage_queues"]

  if emergency_state.get("active") and has_existing_non_empty:
    non_empty_new = sum(1 for q in ALL_QUEUES if len(confirmed_slots.get(q, [])) > 0)
    non_empty_prev = sum(
        1 for q in ALL_QUEUES
        if (isinstance(existing_30m.get(q), list) and len(existing_30m.get(q)) > 0)
        or (isinstance(existing_queues.get(q), list) and len(existing_queues.get(q)) > 0)
    )
    if non_empty_prev >= 6 and non_empty_new <= 3 and global_cancel_state.get("ts", 0.0) <= 0.0:
      for q in ALL_QUEUES:
        ex_sls = existing_30m.get(q)
        if isinstance(ex_sls, list):
          confirmed_slots[q] = sorted({s for s in ex_sls if isinstance(s, int) and 0 <= s < 48})
        else:
          confirmed_slots[q] = hours_to_slots(existing_queues.get(q, []))
      no_outage_confirmed = []
      guard_msg = "Предохранитель аварии: во время emergency.active сохранены предыдущие графики (они могут не действовать)"
      warnings.append(guard_msg)
      log_msg("WARN", guard_msg)

  if total_matched == 0 and all_computed_empty and has_existing_non_empty:
    if prev_is_same_day:
      guard_msg = "Предохранитель: источники не вернули расписания, сохранён предыдущий непустой schedule.json"
      warnings.append(guard_msg)
      log_msg("WARN", guard_msg)
      for q in ALL_QUEUES:
        ex_sls = existing_30m.get(q)
        if isinstance(ex_sls, list):
          confirmed_slots[q] = sorted({s for s in ex_sls if isinstance(s, int) and 0 <= s < 48})
        else:
          confirmed_slots[q] = hours_to_slots(existing_queues.get(q, []))
      if isinstance(existing_data.get("no_outage_queues"), list):
        no_outage_confirmed = existing_data["no_outage_queues"]
    else:
      guard_msg = "Новый день без графиков: вчерашний schedule.json не перенесён на текущие сутки"
      warnings.append(guard_msg)
      log_msg("WARN", guard_msg)
      confirmed_slots = {q: [] for q in ALL_QUEUES}
      no_outage_confirmed = []

  # Консенсусное голосование по графику на завтра (без слепой склейки каналов)
  tomorrow_slots = {}
  for q in ALL_QUEUES:
    tom_obs_q = tomorrow_obs_by_q.get(q) or []
    if tom_obs_q:
      tom_sls, _, _, _ = resolve_consensus_for_queue(tom_obs_q)
      if tom_sls:
        tomorrow_slots[q] = tom_sls

  if (
      not tomorrow_slots
      and now_dt.hour >= 16
      and existing_data.get("tomorrow_date") == tomorrow_prefix
  ):
    if isinstance(existing_data.get("tomorrow_queues_30m"), dict):
      tomorrow_slots = existing_data["tomorrow_queues_30m"]
    elif isinstance(existing_data.get("tomorrow_queues"), dict):
      tomorrow_slots = {q: hours_to_slots(hrs) for q, hrs in existing_data["tomorrow_queues"].items() if isinstance(hrs, list)}

  final_notices = deduplicate_notices(notices_bucket, limit=15)
  if not final_notices and isinstance(existing_data.get("notices"), list):
    prev_upd = str(existing_data.get("updated_at", ""))
    if prev_upd.startswith(today_prefix):
      filtered_prev = [
          n for n in existing_data["notices"]
          if isinstance(n, dict)
          and not is_notice_text_outdated(f"{n.get('title', '')}\n{n.get('text', '')}", now_dt)
          and classify_notice(n.get("text", ""), default_category="water" if n.get("category") == "water" else None) is not None
          and not (
              n.get("category") == "water"
              and MILITARY_OR_BUVET_NOISE_RE.search(f"{n.get('title', '')}\n{n.get('text', '')}")
              and not WATER_OUTAGE_ACTION_RE.search(f"{n.get('title', '')}\n{n.get('text', '')}")
          )
      ]
      final_notices = filtered_prev[:15]

  active_sources = sum(1 for v in source_reports.values() if v.startswith("ok"))
  failed_sources = [
      k for k, v in source_reports.items()
      if not v.startswith("ok") and not v.startswith("skip")
  ]

  reference_only = bool(total_matched == 0 and web_table_hints)
  if reference_only:
    for q in ALL_QUEUES:
      if web_table_hints.get(q):
        single_slots[q] = web_table_hints[q]
    warnings.append("odessa_web_table: показаны только справочные интервалы (не подтверждено ДТЭК)")

  confirmed_hours_compat = {q: slots_to_hours(confirmed_slots[q]) for q in ALL_QUEUES}
  single_hours_compat = {q: slots_to_hours(single_slots[q]) for q in ALL_QUEUES}

  prev_changed_at = existing_data.get("schedule_changed_at") or existing_data.get("updated_at")
  prev_today_norm = {
      q: sorted({s for s in (existing_30m.get(q) if isinstance(existing_30m.get(q), list) else hours_to_slots(existing_queues.get(q, []))) if isinstance(s, int) and 0 <= s < 48})
      for q in ALL_QUEUES
  }
  prev_no_outage_norm = sorted(existing_data.get("no_outage_queues") or []) if isinstance(existing_data.get("no_outage_queues"), list) else []
  prev_tom_30m_raw = existing_data.get("tomorrow_queues_30m") if isinstance(existing_data.get("tomorrow_queues_30m"), dict) else {}
  prev_tom_norm = {
      q: sorted({s for s in prev_tom_30m_raw.get(q, []) if isinstance(s, int) and 0 <= s < 48})
      for q in ALL_QUEUES if prev_tom_30m_raw.get(q)
  }
  prev_tom_date = existing_data.get("tomorrow_date") if prev_tom_norm else None
  new_tom_date = tomorrow_prefix if tomorrow_slots else None

  reset_today = os.environ.get("RESET_TODAY_SCHEDULE", "").strip().lower() in ("1", "true", "yes")
  if reset_today and total_matched == 0:
    confirmed_slots = {q: [] for q in ALL_QUEUES}
    no_outage_confirmed = []
    confirmed_hours_compat = {q: [] for q in ALL_QUEUES}

  schedule_changed = (
      not prev_changed_at
      or prev_today_norm != confirmed_slots
      or prev_no_outage_norm != sorted(no_outage_confirmed)
      or prev_tom_date != new_tom_date
      or prev_tom_norm != tomorrow_slots
  )
  schedule_changed_at = now_str if schedule_changed else prev_changed_at

  force_cancel = os.environ.get("FORCE_CANCEL_TODAY", "").strip().lower() in ("1", "true", "yes")
  if force_cancel:
    for q in ALL_QUEUES:
      confirmed_slots[q] = [s for s in confirmed_slots.get(q, []) if s < cur_slot]
      if not confirmed_slots[q] and q not in no_outage_confirmed:
        no_outage_confirmed.append(q)

  sticky_cancel = (not reset_today) and bool(
      prev_is_same_day
      and existing_data.get("preliminary_cancel_today") is True
      and total_matched == 0
      and recognized_queues_count < 6
  )
  if sticky_cancel:
    for q in ALL_QUEUES:
      confirmed_slots[q] = [s for s in confirmed_slots.get(q, []) if s < cur_slot]
      if not confirmed_slots[q] and q not in no_outage_confirmed:
        no_outage_confirmed.append(q)

  global_cancel_applied = bool(
      force_cancel or sticky_cancel or (
      global_cancel_state.get("ts", 0.0) > 0.0
      and prev_is_same_day
      and all(len(confirmed_slots.get(q, [])) == 0 or max(confirmed_slots.get(q, [])) < cur_slot for q in ALL_QUEUES)
      )
  )

  em_ts = float(emergency_state.get("ts") or 0.0)
  em_age_minutes = round((now_dt.timestamp() - em_ts) / 60.0, 1) if em_ts > 0 else 0.0
  fresh_after_em_sources = set()
  if emergency_state.get("active") and em_ts > 0:
    for q in ALL_QUEUES:
      for obs in (today_obs_by_q.get(q) or []):
        obs_ts = float(obs.get("ts") or 0.0)
        if obs_ts > em_ts + 60:
          src_name = obs.get("source")
          if src_name:
            fresh_after_em_sources.add(src_name)

  # Переходный (мягкий) режим: официальной отмены ещё не было, но либо
  # >= 2 источника прислали свежие графики после старта аварии, либо прошло >= 90 мин без новых подтверждений
  schedules_resumed = bool(
      emergency_state.get("active") and len(fresh_after_em_sources) >= 2
  )
  em_soft_warning = bool(
      emergency_state.get("active") and (schedules_resumed or em_age_minutes >= 90.0)
  )

  alerts_energy_snap = fetch_alerts_energy_tg_snapshot(now_dt, prev_snap=existing_data.get('alerts_energy'))
  source_reports["alerts_energy_tg"] = (
      f"ok (matches: {alerts_energy_snap.get('matches_count', 0)})"
      if alerts_energy_snap.get("ok")
      else f"err: {alerts_energy_snap.get('error', 'err')}"
  )

  result = {
      "updated_at": now_str,
      "schedule_changed_at": schedule_changed_at,
      "updated_hour": cur_hour,
      "slot_minutes": 30,
      "region": "Odesa",
      "status": (
          "no_schedule_today"
          if (total_matched == 0 and all(len(v) == 0 for v in confirmed_slots.values()))
          else f"consensus_{active_sources}_of_{len(source_reports)}_sources"
      ),
      "preliminary_cancel_today": global_cancel_applied,
      "reference_only": reference_only,
      "emergency": {
          "active": bool(emergency_state.get("active")),
          "soft_warning": em_soft_warning,
          "schedules_resumed": schedules_resumed,
          "resumed_sources_count": len(fresh_after_em_sources),
          "age_minutes": em_age_minutes,
          "text": emergency_state.get("text", ""),
          "time": emergency_state.get("time", ""),
      },
      "no_outage_queues": no_outage_confirmed,
      "failed_sources": failed_sources,
      "warnings": warnings,
      "sources": source_reports,
      "samples": samples,
      "queues_30m": confirmed_slots,
      "queues": confirmed_hours_compat,
      "single_source_hints_30m": single_slots,
      "single_source_hints": single_hours_compat,
      "alerts_energy": alerts_energy_snap,
      "notices": final_notices,
  }
  if tomorrow_slots:
    result["tomorrow_date"] = tomorrow_prefix
    result["tomorrow_queues_30m"] = tomorrow_slots
    result["tomorrow_queues"] = {q: slots_to_hours(sls) for q, sls in tomorrow_slots.items()}

  with open("schedule.json", "w", encoding="utf-8") as f:
    json.dump(result, f, ensure_ascii=False, indent=2)
  elapsed = time.monotonic() - t0
  log_msg("INFO", f"Saved schedule.json at {now_str} in {elapsed:.2f}s, active_sources={active_sources}, notices={len(final_notices)}")

  send_fcm_push_notifications(
      now_dt=now_dt,
      today_prefix=today_prefix,
      tomorrow_prefix=tomorrow_prefix,
      confirmed_slots=confirmed_slots,
      tomorrow_slots=tomorrow_slots,
      prev_today_norm=prev_today_norm,
      prev_tom_norm=prev_tom_norm,
      prev_changed_at=prev_changed_at,
      emergency_state=emergency_state,
      existing_data=existing_data,
  )


if __name__ == "__main__":
  run_consensus_parser() 
