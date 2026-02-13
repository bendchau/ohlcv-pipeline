import argparse
import ccxt
import time
import sqlalchemy
import pandas as pd
import psutil
import os
import gc
from concurrent.futures import ThreadPoolExecutor, as_completed

from utils.db_utils import get_engine, upsert_df
from utils.config_utils import load_config
from utils.data_fetch_utils import (
    get_max_threads,
    fetch_gap_in_chunks,
    mark_gap_resolved,
    mark_gap_abandoned,
    increment_retry_count,
    _ts,
    calculate_fill_pct,
    get_ccxt_exchange
)

# ---------------------------------------------------------------------------
# In-memory Fill Progress Tracker
# ---------------------------------------------------------------------------

class FillProgressTracker:
    def __init__(self, max_size=1000):
        self.cache = {}
        self.max_size = max_size

    def update(self, key, pct):
        if key in self.cache:
            self.cache[key]["last_pct"] = pct
            self.cache[key]["no_progress"] = 0
        else:
            if len(self.cache) >= self.max_size:
                self.cache.pop(next(iter(self.cache)))
            self.cache[key] = {"last_pct": pct, "no_progress": 0}

    def check_progress(self, key, new_pct):
        if key not in self.cache:
            self.update(key, new_pct)
            return True  # first time, treat as progress

        last_pct = self.cache[key]["last_pct"]
        if new_pct > last_pct:
            self.update(key, new_pct)
            return True  # progress made
        else:
            self.cache[key]["no_progress"] += 1
            return False

    def should_abandon(self, key, threshold=5):
        return key in self.cache and self.cache[key]["no_progress"] >= threshold

fill_tracker = FillProgressTracker()

# ---------------------------------------------------------------------------
# Core Helpers
# ---------------------------------------------------------------------------

def parse_args():
    parser = argparse.ArgumentParser()
    parser.add_argument("--scraper_id", type=int, required=True)
    parser.add_argument("--batch_size", type=int, default=20)
    parser.add_argument("--max_retries", type=int, default=10)
    parser.add_argument("--verbose", action="store_true")
    return parser.parse_args()

def mark_abandoned_gaps(engine, table, max_retries, verbose=False):
    with engine.begin() as conn:
        result = conn.execute(sqlalchemy.text(f"""
            UPDATE {table}
            SET resolution_status = 'abandoned'
            WHERE (resolution_status IS NULL OR resolution_status NOT IN ('resolved', 'abandoned', 'unrecoverable'))
              AND retry_count >= :max_retries
        """), {"max_retries": max_retries})
        if verbose and result.rowcount > 0:
            print(f"[TEMPLOG][ABANDON] Marked {result.rowcount} gaps abandoned")

def process_gap(engine, config, exchange, symbol, timeframe, gap_start, gap_end, scraper_id, verbose=False):
    table = "missing_chunks_historical"
    gap_start = _ts(gap_start)
    gap_end = _ts(gap_end)

    if verbose:
        print(f"[TEMPLOG][PROCESS_GAP] {exchange} {symbol} {gap_start} → {gap_end}")

    try:
        fetch_limit = config["exchanges"][exchange]["fetch_limit"]
        rate_limit = config["exchanges"][exchange]["rate_limit_per_sec"]
        ex = get_ccxt_exchange(exchange, config, symbol)

        df = fetch_gap_in_chunks(
            ex=ex,
            symbol=symbol,
            start_time=gap_start,
            end_time=gap_end,
            fetch_limit=fetch_limit,
            rate_limit_per_sec=rate_limit,
            verbose=verbose,
        )

        fill_pct, actual_rows, expected_rows = calculate_fill_pct(
            engine, "ohlcv", exchange, symbol, gap_start, gap_end, timeframe
        )

        if fill_pct > 0.999:
            if not df.empty:
                if "timestamp" not in df.columns or df["timestamp"].isnull().any():
                    raise ValueError(f"[heal] Invalid timestamps in {exchange} {symbol} response")
                df["timestamp"] = df["timestamp"].map(_ts)
                df["exchange"] = exchange
                df["symbol"] = symbol
                df["timeframe"] = timeframe
                upsert_df(df, "ohlcv", engine)
            mark_gap_resolved(engine, table, exchange, symbol, gap_start, gap_end)
            if verbose:
                print(f"[TEMPLOG][RESOLVE] ✅ Fully healed {exchange} {symbol} {gap_start} → {gap_end}")
            return

        gap_key = (exchange, symbol, str(gap_start), str(gap_end))
        progress_made = fill_tracker.check_progress(gap_key, fill_pct)

        if not progress_made:
            increment_retry_count(engine, table, exchange, symbol, gap_start, gap_end)
            if fill_tracker.should_abandon(gap_key):
                mark_gap_abandoned(engine, table, exchange, symbol, gap_start, gap_end)
                if verbose:
                    print(f"[TEMPLOG][ABANDON] ❌ No progress for 5 tries: {exchange} {symbol} [{gap_start} → {gap_end}]")
        else:
            if verbose:
                print(f"[TEMPLOG][RETRY_OK] ⏳ Partial heal: {actual_rows}/{expected_rows} ({fill_pct:.2%}) for {exchange} {symbol}")

    except Exception as e:
        increment_retry_count(engine, table, exchange, symbol, gap_start, gap_end)
        err_msg = str(e)
        if "too long ago" in err_msg or "unrecoverable" in err_msg.lower():
            mark_gap_abandoned(engine, table, exchange, symbol, gap_start, gap_end)
            if verbose:
                print(f"[TEMPLOG][ABANDON] ❌ Exception-based abandon: {exchange} {symbol} [{gap_start} → {gap_end}] due to: {err_msg}")
        else:
            raise
    finally:
        if 'df' in locals():
            del df
        gc.collect()

# ---------------------------------------------------------------------------
# Main
# ---------------------------------------------------------------------------

def main():
    args = parse_args()
    engine = get_engine(low_concurrency=True)
    config = load_config(args.scraper_id)

    mark_abandoned_gaps(engine, "missing_chunks_historical", args.max_retries, verbose=args.verbose)

    df = pd.read_sql_query(sqlalchemy.text("""
        SELECT * FROM missing_chunks_historical
        WHERE resolution_status IS NULL
          AND retry_count < :max_retries
          AND scraper_id = :scraper_id
        ORDER BY gap_start
        LIMIT :limit
    """), engine, params={
        "max_retries": args.max_retries,
        "scraper_id": args.scraper_id,
        "limit": args.batch_size,
    })

    if df.empty:
        print(f"[heal] No historical gaps to heal for scraper_id={args.scraper_id}")
        return

    if args.verbose:
        print(f"[heal] Healing {len(df)} historical gaps for scraper_id={args.scraper_id}")

    with ThreadPoolExecutor(max_workers=min(get_max_threads(), 8)) as pool:
        futures = [
            pool.submit(
                process_gap,
                engine,
                config,
                row["exchange"],
                row["symbol"],
                row["timeframe"],
                row["gap_start"],
                row["gap_end"],
                args.scraper_id,
                args.verbose
            )
            for _, row in df.iterrows()
        ]

        for future in as_completed(futures):
            try:
                future.result()
            except Exception as e:
                print(f"[heal] ERROR in gap healing: {e}")

    print(f"[MEM] RSS after batch: {psutil.Process(os.getpid()).memory_info().rss / 1024**2:.2f} MB")

if __name__ == "__main__":
    main()
