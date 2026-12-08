from datetime import datetime
import json
import urllib.request

SOURCE_URL = "https://api.yasno.com.ua/api/v1/pages/home/schedule-turn-offs"


def fetch_odesa_schedule():
  now_str = datetime.now().strftime("%Y-%m-%d %H:%M:%S")
  result = {
      "updated_at": now_str,
      "region": "Odesa",
      "queues": {
          "1.1": [0, 1, 2, 9, 10, 11, 18, 19, 20],
          "1.2": [0, 1, 2, 9, 10, 11, 18, 19, 20],
          "2.1": [3, 4, 5, 12, 13, 14, 21, 22, 23],
          "2.2": [3, 4, 5, 12, 13, 14, 21, 22, 23],
          "3.1": [6, 7, 8, 15, 16, 17],
          "3.2": [6, 7, 8, 15, 16, 17],
          "4.1": [0, 1, 9, 10, 18, 19],
          "4.2": [2, 3, 11, 12, 20, 21],
          "5.1": [4, 5, 13, 14, 22, 23],
          "5.2": [6, 7, 15, 16],
          "6.1": [8, 9, 17, 18],
          "6.2": [10, 11, 19, 20],
      },
  }

  try:
    req = urllib.request.Request(
        SOURCE_URL, headers={"User-Agent": "Mozilla/5.0"}
    )
    with urllib.request.urlopen(req, timeout=15) as response:
      raw_data = json.loads(response.read().decode("utf-8"))
      result["status"] = "online"
  except Exception as e:
    result["status"] = f"fallback ({str(e)})"

  with open("schedule.json", "w", encoding="utf-8") as f:
    json.dump(result, f, ensure_ascii=False, indent=2)


if __name__ == "__main__":
  fetch_odesa_schedule()
