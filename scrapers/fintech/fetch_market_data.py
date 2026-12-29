"""
FinTech Market OHLCV Extractor (Binance Public Market Data API)
---------------------------------------------------------------
Fetches live hourly OHLCV candlestick data (klines) for top crypto trading
pairs from Binance's public zero-auth endpoint (`data-api.binance.vision`)
and writes idempotent JSON Lines (.jsonl) files to the Raw zone.

Medallion Architecture principle:
- Keep Extract thin: raw price/volume strings and millisecond timestamps are
  preserved untouched so Apache Spark (Scala & PySpark) handles type casting,
  feature engineering, deduplication, and anomaly detection downstream.
"""

import argparse
import json
import os
import sys
import time
from datetime import datetime, timezone
from pathlib import Path

import requests

BASE_URL = "https://data-api.binance.vision/api/v3/klines"
HEADERS = {"User-Agent": "Mozilla/5.0"}


def fetch_symbol_klines(
    session: requests.Session,
    symbol: str,
    interval: str,
    limit: int,
) -> list[dict]:
    """Fetch raw klines for one trading pair and return Raw JSONL records."""
    params = {
        "symbol": symbol.upper(),
        "interval": interval,
        "limit": limit,
    }
    response = session.get(BASE_URL, params=params, headers=HEADERS, timeout=20)
    response.raise_for_status()
    klines = response.json()

    fetched_at = datetime.now(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")
    records = []
    for k in klines:
        if not isinstance(k, list) or len(k) < 11:
            continue
        records.append(
            {
                "symbol": symbol.upper(),
                "interval": interval,
                "open_time_ms": k[0],
                "open_raw": str(k[1]),
                "high_raw": str(k[2]),
                "low_raw": str(k[3]),
                "close_raw": str(k[4]),
                "volume_raw": str(k[5]),
                "close_time_ms": k[6],
                "quote_volume_raw": str(k[7]),
                "trade_count": int(k[8]),
                "taker_buy_base_vol_raw": str(k[9]),
                "taker_buy_quote_vol_raw": str(k[10]),
                "fetched_at": fetched_at,
                "source_url": response.url,
            }
        )
    return records


def write_jsonl(records: list[dict], filepath: Path) -> None:
    """Write records as JSON Lines (one JSON object per line)."""
    filepath.parent.mkdir(parents=True, exist_ok=True)
    with filepath.open("w", encoding="utf-8") as fh:
        for row in records:
            fh.write(json.dumps(row) + "\n")


def parse_args() -> argparse.Namespace:
    parser = argparse.ArgumentParser(
        description="Fetch live OHLCV market candles from Binance Public API into Raw JSONL."
    )
    parser.add_argument(
        "--symbols",
        default="BTCUSDT,ETHUSDT,SOLUSDT,BNBUSDT,XRPUSDT",
        help="Comma-separated Binance trading pairs.",
    )
    parser.add_argument(
        "--interval",
        default="1h",
        help="Candle interval (e.g. 1h, 4h, 1d).",
    )
    parser.add_argument(
        "--limit",
        type=int,
        default=336,
        help="Number of candles per symbol (336 = 14 days of 1h candles, max 1000).",
    )
    parser.add_argument(
        "--output-dir",
        default=os.environ.get("RAW_DIR", "/opt/airflow/data/raw/fintech"),
        help="Output directory for raw JSONL files.",
    )
    parser.add_argument(
        "--delay",
        type=float,
        default=0.15,
        help="Delay in seconds between API requests.",
    )
    return parser.parse_args()


def main() -> int:
    args = parse_args()
    symbols = [s.strip().upper() for s in args.symbols.split(",") if s.strip()]
    output_dir = Path(args.output_dir)

    total_rows = 0
    total_files = 0
    session = requests.Session()

    for symbol in symbols:
        try:
            rows = fetch_symbol_klines(session, symbol, args.interval, args.limit)
            if rows:
                out_file = output_dir / f"market_{symbol}_{args.interval}.jsonl"
                write_jsonl(rows, out_file)
                total_rows += len(rows)
                total_files += 1
                print(f"[OK] {symbol} ({args.interval}) -> {len(rows)} candles")
            else:
                print(f"[WARN] {symbol} ({args.interval}) -> 0 candles")
        except Exception as exc:
            print(f"[ERROR] {symbol}: {exc}", file=sys.stderr)
        time.sleep(args.delay)

    print(f"\nDone! Wrote {total_rows} total candles across {total_files} files in {output_dir}")
    return 0 if total_rows > 0 else 1


if __name__ == "__main__":
    sys.exit(main())
