import argparse
import sqlalchemy
import pandas as pd
import time
from utils.db_utils import get_engine, upsert_df
from utils.config_utils import load_config
from utils.data_fetch_utils import (
    fetch_gap_in_chunks,
    mark_gap_resolved,
    mark_gap_abandoned,
    increment_retry_count,
    calculate_fill_pct,
    _ts,
    get_ccxt_exchange,   # <<—— add this!
)

# In-memory Fill Progress Tracker for manual healing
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
            return True  # first attempt counts as progress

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

def reattempt_abandoned_gap_heal(scraper_id, mode, fetch_limit=1000, timeframe="1m", verbose=True):
    table = f"missing_chunks_{mode}"
    ohlcv_table = "ohlcv"

    config = load_config()
    engine = get_engine()

    assignments = config.get("scraper_assignments", {}).get(str(scraper_id), [])
    if not assignments:
        print(f"[WARN] No assignments for scraper_id={scraper_id}")
        return

    print(f"[START] Re-attempting healing for *abandoned* gaps over {len(assignments)} assignments")
    with engine.begin() as conn:
        for exchange_name, symbol in assignments:
            print(f"[CHECK] {exchange_name} {symbol}")

            # PATCH: Instantiate exchange using per-symbol credentials
            ex = get_ccxt_exchange(exchange_name, config, symbol)

            rows = conn.execute(sqlalchemy.text(f"""
                SELECT gap_start, gap_end, retry_count
                FROM {table}
                WHERE exchange = :exchange AND symbol = :symbol
                  AND resolution_status = 'abandoned'
            """), {
                "exchange": exchange_name,
                "symbol": symbol,
            }).fetchall()

            if not rows:
                if verbose:
                    print(f"[SKIP] No abandoned gaps for {exchange_name} {symbol}")
                continue

            for row in rows:
                gap_start = _ts(row.gap_start)
                gap_end = _ts(row.gap_end)
                gap_key = (exchange_name, symbol, str(gap_start), str(gap_end))
                if verbose:
                    print(f"[HEAL] {exchange_name} {symbol} {gap_start} — {gap_end} (retry={row.retry_count})")
                try:
                    # Fetch gap in chunks (paginated)
                    df = fetch_gap_in_chunks(
                        ex=ex,
                        symbol=symbol,
                        start_time=gap_start,
                        end_time=gap_end,
                        fetch_limit=fetch_limit,
                        verbose=verbose,
                    )

                    # Calculate fill percent
                    fill_pct, actual_rows, expected_rows = calculate_fill_pct(
                        engine, ohlcv_table, exchange_name, symbol, gap_start, gap_end, timeframe
                    )

                    if fill_pct >= 1.0:
                        if not df.empty:
                            df["exchange"] = exchange_name
                            df["symbol"] = symbol
                            df["timeframe"] = timeframe
                            upsert_df(df, ohlcv_table, engine)
                        mark_gap_resolved(engine, table, exchange_name, symbol, gap_start, gap_end)
                        if verbose:
                            print(f"[RESOLVE] Fully healed {exchange_name} {symbol} {gap_start} → {gap_end} ({actual_rows} rows)")
                        continue

                    progress_made = fill_tracker.check_progress(gap_key, fill_pct)
                    if not progress_made:
                        increment_retry_count(engine, table, exchange_name, symbol, gap_start, gap_end)
                        if fill_tracker.should_abandon(gap_key):
                            mark_gap_abandoned(engine, table, exchange_name, symbol, gap_start, gap_end)
                            if verbose:
                                print(f"[ABANDON] No progress after 5 retries for {exchange_name} {symbol} {gap_start} → {gap_end}")
                    else:
                        if verbose:
                            print(f"[RETRY_OK] Partial heal {actual_rows}/{expected_rows} ({fill_pct:.2%}) for {exchange_name} {symbol}")

                except Exception as e:
                    print(f"[ERROR] Failed healing: {exchange_name} {symbol} [{gap_start}–{gap_end}]: {e}")

                time.sleep(1)  # avoid API rate limits or overload

if __name__ == "__main__":
    parser = argparse.ArgumentParser()
    parser.add_argument("--scraper_id", type=int, required=True)
    parser.add_argument("--mode", choices=["live", "historical"], required=False)
    parser.add_argument("--fetch_limit", type=int, default=1000)
    parser.add_argument("--timeframe", type=str, default="1m")
    parser.add_argument("--quiet", action="store_true")
    args = parser.parse_args()

    modes = [args.mode] if args.mode else ["live", "historical"]
    for mode in modes:
        print(f"\n=== Healing *abandoned* gaps for mode: {mode} ===")
        reattempt_abandoned_gap_heal(
            scraper_id=args.scraper_id,
            mode=mode,
            fetch_limit=args.fetch_limit,
            timeframe=args.timeframe,
            verbose=not args.quiet
        )
