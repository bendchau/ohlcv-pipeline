import argparse
from datetime import datetime, timedelta, timezone
import pandas as pd
import sqlalchemy
from concurrent.futures import ThreadPoolExecutor, as_completed

from utils.db_utils import get_engine
from utils.config_utils import load_config
from utils.data_fetch_utils import (
    _ts,
    log_missing_chunk_live,
    coalesce_missing_gaps,
    split_large_gaps_into_chunks,
)

def parse_args():
    parser = argparse.ArgumentParser()
    parser.add_argument("--scraper_id", type=int, required=True)
    parser.add_argument("--minutes_back", type=int, default=1440,
                        help="Fallback lookback if scraper_state is missing")
    parser.add_argument("--chunk_size_minutes", type=int, default=60*24*7)
    parser.add_argument("--verbose", action="store_true")
    return parser.parse_args()

def get_last_scraped_map(engine, scraper_id):
    with engine.connect() as conn:
        df = pd.read_sql(
            sqlalchemy.text("""
                SELECT exchange, symbol, last_scraped_at
                FROM scraper_state
                WHERE scraper_id = :scraper_id
            """),
            conn,
            params={"scraper_id": scraper_id}
        )
    return {
        (row["exchange"], row["symbol"]): pd.Timestamp(row["last_scraped_at"]).tz_convert("UTC")
        for _, row in df.iterrows() if row["last_scraped_at"] is not None
    }

def scan_gaps_for_pair(engine, exchange, symbol, start_time, end_time, chunk_size_minutes, verbose=False):
    chunk_size = timedelta(minutes=chunk_size_minutes)
    current = start_time
    all_gaps = []

    while current < end_time:
        chunk_end = min(current + chunk_size, end_time)
        try:
            with engine.connect() as conn:
                df = pd.read_sql(
                    sqlalchemy.text("""
                        SELECT timestamp FROM ohlcv
                        WHERE exchange = :exchange AND symbol = :symbol
                          AND timestamp >= :start AND timestamp < :end
                        ORDER BY timestamp
                    """),
                    conn,
                    params={
                        "exchange": exchange,
                        "symbol": symbol,
                        "start": _ts(current),
                        "end": _ts(chunk_end),
                    }
                )
        except Exception as e:
            if verbose:
                print(f"[SCAN][ERROR] {exchange} {symbol} {current} → {chunk_end}: {e}")
            current = chunk_end
            continue

        timestamps = pd.to_datetime(df["timestamp"]) if not df.empty else pd.Series(dtype="datetime64[ns]")
        full_range = pd.date_range(start=current, end=chunk_end - timedelta(minutes=1), freq="1min")
        missing = full_range.difference(timestamps)

        gap_start = None
        prev = None
        for ts in missing:
            if gap_start is None:
                gap_start = ts
                prev = ts
                continue
            if ts - prev == timedelta(minutes=1):
                prev = ts
            else:
                gap_end = prev + timedelta(minutes=1)
                all_gaps.append((gap_start, gap_end))
                gap_start = ts
                prev = ts
        if gap_start is not None:
            gap_end = prev + timedelta(minutes=1)
            all_gaps.append((gap_start, gap_end))

        current = chunk_end

    if all_gaps:
        df_out = pd.DataFrame([{
            "exchange": exchange,
            "symbol": symbol,
            "gap_start": _ts(g0).replace(second=0, microsecond=0),
            "gap_end": _ts(g1).replace(second=0, microsecond=0),
            "timeframe": "1m",
            "source": "live_backfill_resume",
            "notes": None
        } for g0, g1 in all_gaps])

        for _, row in df_out.iterrows():
            log_missing_chunk_live(
                exchange=row["exchange"],
                symbol=row["symbol"],
                gap_start=row["gap_start"],
                gap_end=row["gap_end"],
                timeframe=row["timeframe"],
                notes=row["source"],
                engine=engine
            )
        if verbose:
            print(f"[SCAN][{exchange} {symbol}] Logged {len(df_out)} gaps.")

def main():
    args = parse_args()
    engine = get_engine()
    config = load_config(args.scraper_id)
    assignments = config["scraper_assignments"].get(str(args.scraper_id), [])

    if not assignments:
        print(f"[backfill_recent_live] No assignments for scraper_id={args.scraper_id}")
        return

    now = pd.Timestamp.now(tz="UTC").floor("min")
    state_map = get_last_scraped_map(engine, args.scraper_id)

    def get_start_time(exchange, symbol):
        return state_map.get(
            (exchange, symbol),
            now - timedelta(minutes=args.minutes_back)
        )

    with ThreadPoolExecutor(max_workers=8) as pool:
        futures = [
            pool.submit(
                scan_gaps_for_pair,
                engine,
                exchange,
                symbol,
                get_start_time(exchange, symbol),
                now,
                args.chunk_size_minutes,
                args.verbose
            )
            for exchange, symbol in assignments
        ]
        for f in as_completed(futures):
            f.result()

    coalesce_missing_gaps(engine, table="missing_chunks_live", scraper_id=args.scraper_id, verbose=args.verbose)
    split_large_gaps_into_chunks(engine, table="missing_chunks_live", chunk_minutes=6000, verbose=args.verbose)

    if args.verbose:
        print("[backfill_recent_live] ✅ Done")

if __name__ == "__main__":
    main()
