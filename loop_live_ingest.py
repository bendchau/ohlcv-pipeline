import argparse
import time
import ccxt
import pandas as pd
import numpy as np

from utils.db_utils import (
    get_engine,
    upsert_live_df,
    upsert_scraper_state,
)
from utils.config_utils import load_config
from utils.data_fetch_utils import (
    fetch_and_validate_ohlcv,
    log_missing_chunk_live,
    get_ccxt_exchange,
    _ts,
    with_symbol_lock,  # ✅ ADD THIS
)

def parse_args():
    parser = argparse.ArgumentParser()
    parser.add_argument("--scraper_id", type=int, required=True)
    parser.add_argument("--lookback_minutes", type=int, default=3,
                        help="How many minutes back to fetch for each symbol")
    parser.add_argument("--sleep", type=int, default=60, help="Loop sleep interval in seconds")
    parser.add_argument("--verbose", action="store_true")
    return parser.parse_args()

def ingest_live(args):
    config = load_config()
    engine = get_engine()
    assignments = config.get("scraper_assignments", {}).get(str(args.scraper_id), [])
    if not assignments:
        print(f"[live_ingest] No assignments found for scraper_id={args.scraper_id}")
        return

    while True:
        print(f"[live_ingest] Starting cycle for scraper_id={args.scraper_id}")
        for exchange, symbol in assignments:
            try:
                fetch_limit = config["exchanges"][exchange]["fetch_limit"]
                rate_limit = config["exchanges"][exchange]["rate_limit_per_sec"]
                ex = get_ccxt_exchange(exchange, config, symbol)
                end_time = pd.Timestamp.utcnow().ceil('min')
                start_time = end_time - pd.Timedelta(minutes=args.lookback_minutes)

                # ✅ Lock per (exchange, symbol)
                try:
                    df = with_symbol_lock(
                        exchange, symbol,
                        lambda: fetch_and_validate_ohlcv(
                            ex=ex,
                            symbol=symbol,
                            start_time=start_time,
                            end_time=end_time,
                            fetch_limit=fetch_limit,
                            rate_limit_per_sec=rate_limit,
                            verbose=args.verbose,
                        ),
                        timeout=0
                    )
                except TimeoutError:
                    if args.verbose:
                        print(f"[LOCKED] {exchange} {symbol} is in use — skipping.")
                    continue

                if df.empty:
                    if args.verbose:
                        print(f"[live_ingest] No new bars for {exchange} {symbol}")
                    continue
                if "timestamp" not in df.columns or df["timestamp"].isnull().any():
                    raise ValueError(f"[live_ingest] Invalid timestamps in {exchange} {symbol} response")
                df["timestamp"] = df["timestamp"].map(_ts)

                df["exchange"] = exchange
                df["symbol"] = symbol
                df["timeframe"] = "1m"
                df["scraper_id"] = args.scraper_id

                df_to_upsert = df.drop(columns=["scraper_id"], errors="ignore")
                batch_size = 25
                n = len(df_to_upsert)
                df_batches = [df_to_upsert.iloc[i:i + batch_size] for i in range(0, n, batch_size)]

                for df_chunk in df_batches:
                    upsert_live_df(df_chunk, "ohlcv", engine)

                upsert_scraper_state(
                    scraper_id=args.scraper_id,
                    exchange=exchange,
                    symbol=symbol,
                    last_scraped_at=df["timestamp"].max(),
                    engine=engine,
                )

                # Gap check
                expected = pd.date_range(start=start_time, end=end_time - pd.Timedelta(minutes=1), freq="1min")
                missing = expected.difference(df["timestamp"])
                if not missing.empty:
                    gap_start = missing.min()
                    gap_end = missing.max() + pd.Timedelta(minutes=1)
                    log_missing_chunk_live(
                        exchange=exchange,
                        symbol=symbol,
                        gap_start=gap_start,
                        gap_end=gap_end,
                        timeframe="1m",
                        notes="live gap",
                        engine=engine,
                    )
                    if args.verbose:
                        print(f"[live_ingest] Missing {len(missing)} bars for {exchange} {symbol}: {gap_start} to {gap_end}")

            except Exception as e:
                print(f"[live_ingest] ERROR {exchange} {symbol}: {e}")

        if args.verbose:
            print(f"[live_ingest] Sleeping {args.sleep}s...\n")
        time.sleep(args.sleep)

if __name__ == "__main__":
    args = parse_args()
    ingest_live(args)
