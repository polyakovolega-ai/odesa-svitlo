from datetime import datetime, timedelta, timezone
import json
import urllib.request

# Открытый JSON-поток с актуальными графиками ДТЭК Одесские электросети (очереди 1.1 - 6.2)
ODESA_DATA_URL = "https://raw.githubusercontent.com/Baskerville42/outage-data-ua/main/data/odesa.json"

FALLBACK_QUEUES = {
    "1.1": [],
    "1.2": [],
    "2.1": [],
    "2.2": [],
    "3.1": [],
    "3.2": [],
    "4.1": [],
    "4.2": [],
    "5.1": [],
    "5.2": [],
    "6.1": [],
    "6.2": [],
}


def get_kyiv_now():
  # Одесское время (UTC+2 зимой / UTC+3 летом — упрощенно UTC+2 для декабря)
  return datetime.now(timezone(timedelta(hours=2)))


def fetch_odesa_schedule():
  now_local = get_kyiv_now()
  now_str = now_local.strftime("%Y-%m-%d %H:%M:%S")
  today_ts = str(
      int(
          datetime(
              now_local.year,
              now_local.month,
              now_local.day,
              tzinfo=timezone(timedelta(hours=2)),
          ).timestamp()
      )
  )

  queues = {k: [] for k in FALLBACK_QUEUES}
  status = "init"
  source_updated = ""

  try:
    req = urllib.request.Request(
        ODESA_DATA_URL, headers={"User-Agent": "Mozilla/5.0"}
    )
    with urllib.request.urlopen(req, timeout=20) as response:
      raw = json.loads(response.read().decode("utf-8"))
      source_updated = raw.get("lastUpdated", "")
      fact_data = raw.get("fact", {}).get("data", {})

      # Берем актуальный день (если точный timestamp не совпал, берем самый свежий ключ)
      day_schedule = fact_data.get(today_ts)
      if not day_schedule and fact_data:
        latest_key = sorted(fact_data.keys())[-1]
        day_schedule = fact_data[latest_key]

      if isinstance(day_schedule, dict):
        for q_key in queues.keys():
          gpv_key = f"GPV{q_key}"
          hours_map = day_schedule.get(gpv_key, {})
          off_hours = []
          for h_str, state in hours_map.items():
            # В формате Baskerville42: "1" = "1".."24" (час суток), "no" / "maybe" = отключение
            try:
              h_idx = int(h_str) - 1
              if 0 <= h_idx <= 23 and str(state) in (
                  "no",
                  "maybe",
                  "first",
                  "second",
              ):
                off_hours.append(h_idx)
            except ValueError:
              continue
          queues[q_key] = sorted(off_hours)
        status = "live_odesa_dtek"
      else:
        status = "no_day_schedule"
  except Exception as e:
    status = f"error: {str(e)}"

  result = {
      "updated_at": now_str,
      "source_updated": source_updated,
      "region": "Odesa",
      "status": status,
      "queues": queues,
  }

  with open("schedule.json", "w", encoding="utf-8") as f:
    json.dump(result, f, ensure_ascii=False, indent=2)


if __name__ == "__main__":
  fetch_odesa_schedule()
