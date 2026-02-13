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
    get_ccxt_exchange,
    with_symbol_lock,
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


def parse_args():
    parser = argparse.ArgumentParser()
    parser.add_argument("--mode", choices=["live", "historical"], required=True)
    parser.add_argument("--scraper_id", type=int, required=True)
    parser.add_argument("--batch_size", type=int, default=20)
    parser.add_argument("--max_retries", type=int, default=10)
    parser.add_argument("--sleep", type=int, default=5, help="Sleep interval when idle (sec)")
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
            print(f"[TEMPLOG][ABANDON] Marked {result.rowcount} gaps abandoned where retry >= {max_retries} in {table}")


def get_assigned_gaps(engine, config, table, scraper_id, batch_size, max_retries, fallback=False):
    assignments = set(config["scraper_assignments"].get(str(scraper_id), []))
    if not assignments:
        return []

    order_clause = "gap_end DESC" if fallback else "gap_start ASC"

    placeholders = ",".join(["(:ex{i}, :sym{i})".format(i=i) for i in range(len(assignments))])
    assignment_dict = {f"ex{i}": ex for i, (ex, _) in enumerate(assignments)}
    assignment_dict.update({f"sym{i}": sym for i, (_, sym) in enumerate(assignments)})
    assignment_dict.update({
        "batch_size": batch_size,
        "max_retries": max_retries,
        "scraper_id": scraper_id,
    })

    query = f"""
        SELECT mc.*
        FROM {table} mc
        JOIN scraper_config sc ON mc.exchange = sc.exchange AND mc.symbol = sc.symbol
        WHERE sc.scraper_id = :scraper_id
          AND (mc.resolution_status IS NULL OR mc.resolution_status != 'resolved')
          AND (mc.retry_count IS NULL OR mc.retry_count < :max_retries)
          AND mc.gap_end - mc.gap_start <= INTERVAL '7 days'
          AND (sc.earliest_timestamp IS NULL OR mc.gap_start >= sc.earliest_timestamp)
          AND (mc.exchange, mc.symbol) IN ({placeholders})
        ORDER BY {order_clause}
        LIMIT :batch_size
    """

    with engine.begin() as conn:
        result = conn.execute(sqlalchemy.text(query), assignment_dict).fetchall()

    return result


def process_gap(engine, config, exchange, symbol, timeframe, gap_start, gap_end, mode, scraper_id, verbose=False):
    gap_start = _ts(gap_start)
    gap_end = _ts(gap_end)
    table = f"missing_chunks_{mode}"

    # === Defensive recheck in case the gap was deleted mid-loop ===
    with engine.begin() as conn:
        result = conn.execute(sqlalchemy.text(f"""
            SELECT 1 FROM {table}
            WHERE exchange = :exchange
              AND symbol = :symbol
              AND gap_start = :gap_start
              AND gap_end = :gap_end
        """), {
            "exchange": exchange,
            "symbol": symbol,
            "gap_start": gap_start,
            "gap_end": gap_end
        }).fetchone()

        if result is None:
            if verbose:
                print(f"[TEMPLOG][SKIP] Gap deleted mid-heal: {exchange} {symbol} [{gap_start} → {gap_end}]")
            return

    if verbose:
        print(f"[TEMPLOG][PROCESS_GAP] {exchange} {symbol} {gap_start} → {gap_end}")

    try:
        fetch_limit = config["exchanges"][exchange]["fetch_limit"]
        rate_limit = config["exchanges"][exchange]["rate_limit_per_sec"]
        ex = get_ccxt_exchange(exchange, config, symbol)

        if mode == "live":
            try:
                df = with_symbol_lock(
                    exchange, symbol,
                    lambda: fetch_gap_in_chunks(
                        ex=ex,
                        symbol=symbol,
                        start_time=gap_start,
                        end_time=gap_end,
                        fetch_limit=fetch_limit,
                        rate_limit_per_sec=rate_limit,
                        verbose=verbose,
                    ),
                    timeout=30
                )
            except TimeoutError:
                if verbose:
                    print(f"[LOCKED] {exchange} {symbol} in use — skipping.")
                return
        else:
            df = fetch_gap_in_chunks(
                ex=ex,
                symbol=symbol,
                start_time=gap_start,
                end_time=gap_end,
                fetch_limit=fetch_limit,
                rate_limit_per_sec=rate_limit,
                verbose=verbose,
            )

        if not df.empty:
            if "timestamp" not in df.columns or df["timestamp"].isnull().any():
                raise ValueError("[ERROR] Invalid timestamps in OHLCV dataframe")
            df["exchange"] = exchange
            df["symbol"] = symbol
            df["timeframe"] = timeframe
            df["timestamp"] = df["timestamp"].map(_ts)
            upsert_df(df, "ohlcv", engine)

        # ⏳ Recalculate fill percent after inserting partial results
        fill_pct, actual_rows, expected_rows = calculate_fill_pct(
            engine, "ohlcv", exchange, symbol, gap_start, gap_end, timeframe
        )

        if fill_pct > 0.999:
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


def main():
    args = parse_args()
    config = load_config(args.scraper_id)
    engine = get_engine(low_concurrency=True)

    attempted_this_round = set()  # Track gaps we've attempted in this round

    while True:
        table = f"missing_chunks_{args.mode}"
        mark_abandoned_gaps(engine, table, args.max_retries, verbose=args.verbose)

        gaps = get_assigned_gaps(engine, config, table, args.scraper_id, args.batch_size, args.max_retries)

        # Filter out gaps we've already attempted this round
        eligible_gaps = [
            row for row in gaps
            if (row.exchange, row.symbol, str(row.gap_start), str(row.gap_end)) not in attempted_this_round
        ]

        if not eligible_gaps:
            # If all current gaps have been attempted, reset and try again
            attempted_this_round.clear()
            if args.verbose:
                print(f"[ROUND-ROBIN] All gaps tried once. Resetting attempt set for next round.")
            time.sleep(args.sleep)
            continue

        if args.verbose:
            print(f"[TEMPLOG][HEAL] Healing {len(eligible_gaps)} new gaps for scraper_id={args.scraper_id}")

        with ThreadPoolExecutor(max_workers=get_max_threads()) as pool:
            futures = {
                pool.submit(
                    process_gap,
                    engine,
                    config,
                    row.exchange,
                    row.symbol,
                    row.timeframe,
                    row.gap_start,
                    row.gap_end,
                    args.mode,
                    args.scraper_id,
                    args.verbose
                ): row for row in eligible_gaps
            }

            for future in as_completed(futures):
                row = futures[future]
                gap_key = (row.exchange, row.symbol, str(row.gap_start), str(row.gap_end))
                attempted_this_round.add(gap_key)  # Mark as attempted
                try:
                    future.result()
                except Exception as e:
                    print(f"[heal] ERROR {row.exchange} {row.symbol}: {e}")

        del futures
        del eligible_gaps
        gc.collect()
        print(f"[MEM] RSS after healing: {psutil.Process(os.getpid()).memory_info().rss / 1024**2:.2f} MB")


if __name__ == "__main__":
    main()
