from collections import defaultdict
from datetime import datetime, timedelta, timezone
import html as html_lib
import json
import os
import re
import subprocess
import tempfile
import urllib.request

SOURCES = [
    {"name": "tg_Sila_GO", "url": "https://t.me/s/Sila_GO"},
    {"name": "tg_xydessa", "url": "https://t.me/s/xydessa"},
    {"name": "tg_svet_odesaa", "url": "https://t.me/s/svet_odesaa"},
    {"name": "tg_svet_odessaa", "url": "https://t.me/s/svet_odessaa"},
    {
        "name": "alerts_energy_odesa",
        "url": "https://alerts.energy/odeska-oblast/dtek-oblenergo",
    },
    {
        "name": "hromadske_od",
        "url": "https://hromadske.od.ua/grafik-vidkliuchen-svitla/",
    },
]

BACKUP_SOURCES = [
    {"name": "backup_tg_dtek_odessa_info", "url": "https://t.me/s/dtek_odesa_info"},
    {"name": "backup_tg_odessa_svitlo", "url": "https://t.me/s/odessa_svitlo"},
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
    r"(світл|свет|дтек|дтэк|черг|очеред|відключ|отключ|графік|график|gpv)",
    re.I,
)


def log_msg(level, message):
  print(f"[{level}] {message}")


def get_kyiv_now():
  return datetime.now(timezone(timedelta(hours=2)))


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


def extract_tg_entries(raw_html):
  """Извлекает последние посты с текстом и ссылками на картинки из t.me/s/."""
  msg_blocks = re.findall(
      r'<div class="tgme_widget_message_bubble".*?(?=<div class="tgme_widget_message_bubble"|$)',
      raw_html,
      flags=re.S | re.I,
  )
  entries = []
  for block in msg_blocks[-25:]:
    text_m = re.search(
        r'<div class="tgme_widget_message_text[^"]*"[^>]*>(.*?)</div>',
        block,
        flags=re.S | re.I,
    )
    txt = ""
    if text_m:
      txt = re.sub(r"<br\s*/?>", "\n", text_m.group(1), flags=re.I)
      txt = re.sub(r"<[^>]+>", " ", txt)
      txt = html_lib.unescape(txt)
      txt = re.sub(r"[ \t]+", " ", txt).strip()

    img_urls = []
    for style_m in re.finditer(
        r'class="tgme_widget_message_photo_wrap"[^>]*style="[^"]*background-image:\s*url\([\'"]([^\'"]+)[\'"]\)',
        block,
        flags=re.I,
    ):
      img_urls.append(html_lib.unescape(style_m.group(1)))

    if txt or img_urls:
      entries.append({"text": txt, "images": img_urls})
  return entries


def strip_generic_html(raw_html):
  text = re.sub(r"<script.*?</script>", " ", raw_html, flags=re.S | re.I)
  text = re.sub(r"<style.*?</style>", " ", text, flags=re.S | re.I)
  text = re.sub(r"<[^>]+>", " ", text)
  text = html_lib.unescape(text)
  return re.sub(r"\s+", " ", text)[-15000:]


def extract_intervals_for_queues(clean_text):
  found = defaultdict(set)
  pattern_q = re.compile(
      r"(?:черг[аиу]|очеред[ьи]|групп[аы]|gpv)?\s*([1-6]\.[12](?:\s*[,таі&/]\s*[1-6]\.[12])*)",
      re.I,
  )
  pattern_time = re.compile(
      r"(?:з|с|від)?\s*([01]?\d|2[0-4])[:\.]([0-5]\d)\s*(?:[-–—]|до)\s*([01]?\d|2[0-4])[:\.]([0-5]\d)"
  )

  for match in pattern_q.finditer(clean_text):
    q_list = re.findall(r"[1-6]\.[12]", match.group(1))
    window = clean_text[match.end() : match.end() + 260]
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


def process_source(src, votes, source_reports, samples, warnings, is_backup=False):
  name = src["name"]
  url = src["url"]
  tag = "BACKUP" if is_backup else "PRIMARY"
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

      if "t.me/s/" in url:
        entries = extract_tg_entries(raw_html)
        light_entries = [e for e in entries if LIGHT_RE.search(e["text"])]
        if not light_entries:
          light_entries = [e for e in entries if e["images"]][-2:]
        else:
          light_entries = light_entries[-2:]

        parts = []
        for e in light_entries:
          if e["text"]:
            parts.append(e["text"])
          for img_url in e["images"][:2]:
            try:
              img_bytes = fetch_image_bytes(img_url)
              ocr_txt = run_tesseract(img_bytes)
              if ocr_txt:
                parts.append(ocr_txt)
            except Exception as img_err:
              log_msg("WARN", f"{name} image fetch error: {type(img_err).__name__}")
              continue
        target_text = "\n".join(parts)
        if name in ("tg_Sila_GO", "tg_xydessa") and target_text:
          samples[name] = target_text[:450]
      else:
        target_text = strip_generic_html(raw_html)

      parsed = extract_intervals_for_queues(target_text)
      matched_q_count = sum(1 for v in parsed.values() if v)
      source_reports[name] = f"ok (queues_found: {matched_q_count})"
      log_msg("INFO", f"[{tag}] {name}: ok, queues_found={matched_q_count}")

      if matched_q_count == 0:
        msg = f"{name}: источник ответил, но интервалы очередей не распознаны"
        warnings.append(msg)
        log_msg("WARN", msg)

      for q, hrs in parsed.items():
        for h in hrs:
          votes[q][h] += 1
      return matched_q_count
  except Exception as e:
    err_detail = f"err: {type(e).__name__}"
    source_reports[name] = err_detail
    msg = f"{name}: {err_detail} ({e})"
    warnings.append(msg)
    log_msg("ERROR", f"[{tag}] {msg}")
    return 0


def run_consensus_parser():
  now_str = get_kyiv_now().strftime("%Y-%m-%d %H:%M:%S")
  votes = {q: defaultdict(int) for q in ALL_QUEUES}
  source_reports = {}
  samples = {}
  warnings = []
  total_matched = 0

  for src in SOURCES:
    total_matched += process_source(src, votes, source_reports, samples, warnings, is_backup=False)

  active_primary = sum(1 for v in source_reports.values() if v.startswith("ok"))
  if active_primary == 0 or total_matched == 0:
    log_msg("WARN", "Основные источники дали слабый результат — подключаем резервные")
    for bsrc in BACKUP_SOURCES:
      total_matched += process_source(bsrc, votes, source_reports, samples, warnings, is_backup=True)

  confirmed_queues = {}
  single_queues = {}
  for q in ALL_QUEUES:
    confirmed = sorted([h for h, cnt in votes[q].items() if cnt >= 2])
    single = sorted([h for h, cnt in votes[q].items() if cnt == 1])
    confirmed_queues[q] = confirmed if confirmed else single
    single_queues[q] = single

  active_sources = sum(1 for v in source_reports.values() if v.startswith("ok"))
  failed_sources = [k for k, v in source_reports.items() if not v.startswith("ok")]

  result = {
      "updated_at": now_str,
      "region": "Odesa",
      "status": f"consensus_{active_sources}_of_{len(source_reports)}_sources",
      "failed_sources": failed_sources,
      "warnings": warnings,
      "sources": source_reports,
      "samples": samples,
      "queues": confirmed_queues,
      "single_source_hints": single_queues,
  }

  with open("schedule.json", "w", encoding="utf-8") as f:
    json.dump(result, f, ensure_ascii=False, indent=2)
  log_msg("INFO", f"Saved schedule.json at {now_str}, active_sources={active_sources}")


if __name__ == "__main__":
  run_consensus_parser()
