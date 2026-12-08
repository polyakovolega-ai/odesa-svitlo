from collections import defaultdict
from datetime import datetime, timedelta, timezone
import json
import re
import urllib.request

# Открытые источники: веб-ленты Telegram-каналов (t.me/s/...) + веб-агрегаторы по Одессе
SOURCES = [
    {"name": "tg_svet_odesaa", "url": "https://t.me/s/svet_odesaa"},
    {"name": "tg_svet_odessaa", "url": "https://t.me/s/svet_odessaa"},
    {"name": "tg_odessa_life", "url": "https://t.me/s/odessalife"},
    {
        "name": "alerts_energy_odesa",
        "url": "https://alerts.energy/odeska-oblast/dtek-oblenergo",
    },
    {
        "name": "hromadske_od",
        "url": "https://hromadske.od.ua/grafik-vidkliuchen-svitla/",
    },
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


def get_kyiv_now():
  return datetime.now(timezone(timedelta(hours=2)))


def strip_html(html_text):
  # Оставляем только свежую нижнюю часть страницы (последние сообщения в t.me/s/)
  text = re.sub(
      r"<script.*?</script>", " ", html_text, flags=re.S | re.I
  )
  text = re.sub(r"<style.*?</style>", " ", text, flags=re.S | re.I)
  text = re.sub(r"<[^>]+>", " ", text)
  text = re.sub(r"\s+", " ", text)
  return text[-18000:]


def extract_intervals_for_queues(clean_text):
  """Ищет в тексте упоминания очередей (1.1..6.2) и привязанные к ним интервалы времени."""
  found = defaultdict(set)

  # Разбиваем текст на локальные фрагменты вокруг упоминания очереди
  pattern_q = re.compile(
      r"(?:черг[аиу]|очеред[ьи]|групп[аы]|gpv)\s*[:\-]?\s*([1-6]\.[12](?:\s*[,таі&]\s*[1-6]\.[12])*)",
      re.I,
  )
  pattern_time = re.compile(
      r"(?:з|с|від)?\s*([01]?\d|2[0-4])[:\.]([0-5]\d)\s*(?:[-–—]|до)\s*([01]?\d|2[0-4])[:\.]([0-5]\d)"
  )

  for match in pattern_q.finditer(clean_text):
    q_list = re.findall(r"[1-6]\.[12]", match.group(1))
    # Смотрим окно в 220 символов после упоминания очереди
    window = clean_text[match.end() : match.end() + 220]
    # Обрезаем окно, если началась следующая очередь
    next_q = pattern_q.search(window)
    if next_q:
      window = window[: next_q.start()]

    for t_match in pattern_time.finditer(window):
      sh, sm, eh, em = map(int, t_match.groups())
      start_h = sh
      end_h = 24 if eh == 0 and em == 0 else (eh + (1 if em >= 30 else 0))
      if end_h <= start_h:
        continue
      for h in range(max(0, start_h), min(24, end_h)):
        for q in q_list:
          found[q].add(h)

  return found


def run_consensus_parser():
  now_str = get_kyiv_now().strftime("%Y-%m-%d %H:%M:%S")
  votes = {q: defaultdict(int) for q in ALL_QUEUES}
  source_reports = {}

  for src in SOURCES:
    name = src["name"]
    url = src["url"]
    try:
      req = urllib.request.Request(
          url,
          headers={
              "User-Agent": (
                  "Mozilla/5.0 (Windows NT 10.0; Win64; x64)"
                  " AppleWebKit/537.36"
              ),
              "Accept-Language": "uk-UA,uk;q=0.9,ru;q=0.8",
          },
      )
      with urllib.request.urlopen(req, timeout=15) as resp:
        raw_html = resp.read().decode("utf-8", errors="ignore")
        clean = strip_html(raw_html)
        parsed = extract_intervals_for_queues(clean)
        matched_q_count = sum(1 for v in parsed.values() if v)
        source_reports[name] = f"ok (queues_found: {matched_q_count})"
        for q, hrs in parsed.items():
          for h in hrs:
            votes[q][h] += 1
    except Exception as e:
      source_reports[name] = f"err: {type(e).__name__}"

  confirmed_queues = {}
  tentative_queues = {}

  for q in ALL_QUEUES:
    # Консенсус: совпало минимум у 2 источников
    confirmed = sorted([h for h, cnt in votes[q].items() if cnt >= 2])
    # Запасной вариант: нашлось хотя бы в 1 источнике
    single = sorted([h for h, cnt in votes[q].items() if cnt == 1])
    confirmed_queues[q] = confirmed if confirmed else single
    tentative_queues[q] = single

  active_sources = sum(
      1 for v in source_reports.values() if v.startswith("ok")
  )
  result = {
      "updated_at": now_str,
      "region": "Odesa",
      "status": f"consensus_{active_sources}_of_{len(SOURCES)}_sources",
      "sources": source_reports,
      "queues": confirmed_queues,
      "single_source_hints": tentative_queues,
  }

  with open("schedule.json", "w", encoding="utf-8") as f:
    json.dump(result, f, ensure_ascii=False, indent=2)


if __name__ == "__main__":
  run_consensus_parser()
