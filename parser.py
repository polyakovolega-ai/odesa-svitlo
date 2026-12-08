from datetime import datetime, timedelta, timezone
import json
import urllib.error
import urllib.request

URLS = [
    (
        "https://raw.githubusercontent.com/Baskerville42/outage-data-ua/main/data/odesa.json"
    ),
    (
        "https://raw.githubusercontent.com/Baskerville42/outage-data-ua/refs/heads/main/data/odesa.json"
    ),
    (
        "https://raw.githubusercontent.com/Baskerville42/outage-data-ua/main/odesa.json"
    ),
]


def fetch_debug():
  now_str = datetime.now(timezone(timedelta(hours=2))).strftime(
      "%Y-%m-%d %H:%M:%S"
  )
  queues = {
      q: []
      for q in [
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
  }
  status = "no_match"
  debug_info = {}

  for url in URLS:
    try:
      req = urllib.request.Request(url, headers={"User-Agent": "Mozilla/5.0"})
      with urllib.request.urlopen(req, timeout=15) as resp:
        raw = json.loads(resp.read().decode("utf-8"))
        status = f"ok_from: {url.split('/')[-1]}"
        if isinstance(raw, dict):
          debug_info["top_keys"] = list(raw.keys())[:15]
          fact = raw.get("fact")
          if isinstance(fact, dict):
            debug_info["fact_keys"] = list(fact.keys())[:15]
            fdata = fact.get("data")
            if isinstance(fdata, dict) and fdata:
              day_keys = sorted(fdata.keys())
              debug_info["day_keys"] = day_keys[-5:]
              last_day = fdata[day_keys[-1]]
              if isinstance(last_day, dict):
                debug_info["sample_group_keys"] = list(last_day.keys())[:15]
                first_k = next(iter(last_day))
                debug_info["sample_first_group"] = last_day[first_k]
        break
    except urllib.error.HTTPError as e:
      debug_info[url] = f"HTTP {e.code}"
    except Exception as e:
      debug_info[url] = str(e)

  out = {
      "updated_at": now_str,
      "region": "Odesa",
      "status": status,
      "debug": debug_info,
      "queues": queues,
  }
  with open("schedule.json", "w", encoding="utf-8") as f:
    json.dump(out, f, ensure_ascii=False, indent=2)


if __name__ == "__main__":
  fetch_debug()
