"""
Historic Hourly Weather Scraper (timeanddate.com)
-------------------------------------------------
Extracts raw hourly weather observations for one or more cities across a date
range and writes idempotent JSON Lines (.jsonl) files to the Raw zone.

Design principle (Medallion Architecture):
- Extract stays thin and fast: raw strings ("6&nbsp;°C", "11 km/h", "87%",
  HTML timestamps) are preserved untouched so Apache Spark (Scala) handles all
  parsing, type casting, deduplication, and analytics in Bronze -> Silver -> Gold.
"""

import argparse
import json
import os
import re
import sys
import time
from datetime import datetime, timedelta, timezone
from pathlib import Path

import requests

BASE_URL = "https://www.timeanddate.com/scripts/cityajax.php"
HEADERS = {
    "User-Agent": "Mozilla/5.0",
}

# Quotes unquoted JavaScript object keys (e.g., {c:[{h:"..."}]}) without
# touching colons inside quoted string values like "00:01" or "https://...".
UNQUOTED_KEY_RE = re.compile(r'([{,])\s*([A-Za-z_][A-Za-z0-9_]*)\s*:')


def parse_js_array(raw_text: str) -> list:
    """Convert timeanddate's JS-style array response into a Python list."""
    text = raw_text.strip()
    if not text or not text.startswith("["):
        return []
    json_ready = UNQUOTED_KEY_RE.sub(r'\1"\2":', text)
    parsed = json.loads(json_ready)
    return parsed if isinstance(parsed, list) else []


def cell_html(cells: list, index: int) -> str:
    """Safely read the 'h' field from a row's cell list."""
    if index < len(cells) and isinstance(cells[index], dict):
        return str(cells[index].get("h", "")).strip()
    return ""


def scrape_city_day(session: requests.Session, city_slug: str, obs_date: datetime) -> list[dict]:
    """Fetch raw hourly weather rows for a single (city_slug, obs_date)."""
    hd = obs_date.strftime("%Y%m%d")
    month = obs_date.strftime("%m")
    year = obs_date.strftime("%Y")
    # Build URL directly so '/' in city_slug is NOT percent-encoded to '%2F'
    # (timeanddate.com rejects '%2F' with 403 Forbidden).
    url = (
        f"{BASE_URL}?n={city_slug}&mode=historic"
        f"&hd={hd}&month={month}&year={year}&json=1"
    )
    response = session.get(url, headers=HEADERS, timeout=20)
    response.raise_for_status()

    entries = parse_js_array(response.text)
    country, city = (city_slug.split("/", 1) + [""])[:2]
    scraped_at = datetime.now(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")

    records = []
    for entry in entries:
        cells = entry.get("c", []) if isinstance(entry, dict) else []
        if len(cells) < 7:
            continue

        records.append(
            {
                "city_slug": city_slug,
                "country": country,
                "city": city,
                "observation_date": obs_date.strftime("%Y-%m-%d"),
                "time_raw": cell_html(cells, 0),
                "temperature_raw": cell_html(cells, 2),
                "weather_raw": cell_html(cells, 3),
                "wind_raw": cell_html(cells, 4),
                "wind_dir_raw": cell_html(cells, 5),
                "humidity_raw": cell_html(cells, 6),
                "barometer_raw": cell_html(cells, 7),
                "visibility_raw": cell_html(cells, 8),
                "scraped_at": scraped_at,
                "source_url": response.url,
            }
        )

    return records


def write_jsonl(records: list[dict], filepath: Path) -> None:
    """Write records as JSON Lines (one JSON object per line, Spark-friendly)."""
    filepath.parent.mkdir(parents=True, exist_ok=True)
    with filepath.open("w", encoding="utf-8") as fh:
        for row in records:
            fh.write(json.dumps(row, ensure_ascii=False) + "\n")


def parse_args() -> argparse.Namespace:
    parser = argparse.ArgumentParser(
        description="Scrape historic hourly weather data from timeanddate.com into Raw JSONL."
    )
    parser.add_argument(
        "--cities",
        default="denmark/aalborg,uk/london,usa/new-york,pakistan/lahore",
        help="Comma-separated city slugs (e.g. 'denmark/aalborg,uk/london').",
    )
    parser.add_argument(
        "--start-date",
        default="2025-01-01",
        help="Start date in YYYY-MM-DD format.",
    )
    parser.add_argument(
        "--days",
        type=int,
        default=14,
        help="Number of days to scrape starting from --start-date.",
    )
    parser.add_argument(
        "--output-dir",
        default=os.environ.get("RAW_DIR", "/opt/airflow/data/raw/weather"),
        help="Output directory for raw JSONL files.",
    )
    parser.add_argument(
        "--delay",
        type=float,
        default=0.25,
        help="Delay in seconds between HTTP requests.",
    )
    return parser.parse_args()


def main() -> int:
    args = parse_args()
    cities = [c.strip() for c in args.cities.split(",") if c.strip()]
    start_dt = datetime.strptime(args.start_date, "%Y-%m-%d")
    output_dir = Path(args.output_dir)

    total_rows = 0
    total_files = 0
    session = requests.Session()

    for city_slug in cities:
        safe_city = city_slug.replace("/", "_")
        for offset in range(args.days):
            obs_date = start_dt + timedelta(days=offset)
            date_tag = obs_date.strftime("%Y%m%d")
            try:
                rows = scrape_city_day(session, city_slug, obs_date)
                if rows:
                    out_file = output_dir / f"weather_{safe_city}_{date_tag}.jsonl"
                    write_jsonl(rows, out_file)
                    total_rows += len(rows)
                    total_files += 1
                    print(f"[OK] {city_slug} | {obs_date.strftime('%Y-%m-%d')} -> {len(rows)} rows")
                else:
                    print(f"[WARN] {city_slug} | {obs_date.strftime('%Y-%m-%d')} -> 0 rows")
            except Exception as exc:
                print(f"[ERROR] {city_slug} | {obs_date.strftime('%Y-%m-%d')}: {exc}", file=sys.stderr)

            time.sleep(args.delay)

    print(f"\nDone! Wrote {total_rows} total rows across {total_files} files in {output_dir}")
    return 0 if total_rows > 0 else 1


if __name__ == "__main__":
    sys.exit(main())
