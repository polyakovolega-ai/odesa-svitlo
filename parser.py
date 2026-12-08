from datetime import datetime, timedelta, timezone
import json
import urllib.request

REPO_TREE_URL = "https://api.github.com/repos/Baskerville42/outage-data-ua/git/trees/main?recursive=1"


def find_files():
  now_str = datetime.now(timezone(timedelta(hours=2))).strftime(
      "%Y-%m-%d %H:%M:%S"
  )
  debug = {}
  status = "searching"

  try:
    req = urllib.request.Request(
        REPO_TREE_URL,
        headers={
            "User-Agent": "Mozilla/5.0",
            "Accept": "application/vnd.github+json",
        },
    )
    with urllib.request.urlopen(req, timeout=15) as resp:
      data = json.loads(resp.read().decode("utf-8"))
      tree = data.get("tree", [])
      json_files = [
          item["path"]
          for item in tree
          if item.get("path", "").endswith(".json")
      ]
      debug["all_json_files"] = json_files
      status = f"found_{len(json_files)}_files"
  except Exception as e:
    status = f"error: {str(e)}"

  out = {
      "updated_at": now_str,
      "region": "Odesa",
      "status": status,
      "debug": debug,
      "queues": {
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
      },
  }
  with open("schedule.json", "w", encoding="utf-8") as f:
    json.dump(out, f, ensure_ascii=False, indent=2)


if __name__ == "__main__":
  find_files()
