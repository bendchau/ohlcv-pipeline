import argparse
import time
import pandas as pd
import sqlalchemy
from datetime import datetime, timedelta, timezone
from utils.db_utils import get_engine, upsert_df
from utils.config_utils import load_config
from utils.data_fetch_utils import _ts, get_ccxt_exchange, coalesce_missing_gaps, split_large_gaps_into_chunks
from concurrent.futures import ThreadPoolExecutor, as_completed
from tqdm import tqdm

import traceback

TIMEFRAME = "1m"
DEFAULT_LOOKBACK_DAYS = 365.25 * 4
MAX_BINSEARCH_STEPS = 22
DEFAULT_TIMEOUT = 900  # seconds (15 min)

def parse_args():
    parser = argparse.ArgumentParser()
    parser.add_argument("--scraper_id", type=int, required=True)
    parser.add_argument("--lookback_days", type=float, default=DEFAULT_LOOKBACK_DAYS)
    parser.add_argument("--chunk_size_days", type=int, default=7)
    parser.add_argument("--force", action="store_true", default=True, help="Overwrite even if earliest_timestamp exists")
    parser.add_argument("--max_workers", type=int, default=1)
    parser.add_argument("--verbose", action="store_true")
    parser.add_argument("--timeout", type=int, default=DEFAULT_TIMEOUT, help="Timeout per pair scan (seconds)")
    return parser.parse_args()

def probe_earliest_candle(ex, symbol, timeframe, lookback_start, lookback_end, fetch_limit, rate_limit, verbose=False):
    left = pd.Timestamp(lookback_start)
    right = pd.Timestamp(lookback_end)
    earliest_found = None
    sleep_time = 1.0 / rate_limit if rate_limit else 1.0
    max_allowed_offset = pd.Timedelta(minutes=2)

    for _ in range(MAX_BINSEARCH_STEPS):
        probe = left + (right - left) / 2
        since = int(probe.timestamp() * 1000)
        if verbose:
            print(f"[PROBE] Trying since={probe} ({since}) for {symbol}")
        time.sleep(sleep_time)

        for attempt in range(3):
            try:
                data = ex.fetch_ohlcv(symbol, timeframe=timeframe, since=since, limit=1)
                if verbose:
                    print(f"[PROBE][RAW] Response for {symbol}: {data}")
                break
            except Exception as e:
                if verbose:
                    print(f"[PROBE][RETRY {attempt+1}] Error at {probe}: {e}")
                if attempt == 2:
                    return None
                time.sleep(1)

        if not data or len(data) == 0:
            left = probe + pd.Timedelta(minutes=1)
            continue

        try:
            raw_ts = data[0][0]
            if not isinstance(raw_ts, (int, float)):
                if verbose:
                    print(f"[PROBE][REJECT] Non-numeric timestamp: {raw_ts}")
                left = probe + pd.Timedelta(minutes=1)
                continue

            ts = pd.to_datetime(raw_ts, unit="ms", utc=True)
            offset = abs((ts - probe).total_seconds())
            if offset > max_allowed_offset.total_seconds():
                if verbose:
                    print(f"[PROBE][REJECT] Offset too far: {ts} vs {probe}")
                left = probe + pd.Timedelta(minutes=1)
                continue

            ohlcv = data[0][1:6]
            if any(pd.isna(x) or x <= 0 for x in ohlcv):
                if verbose:
                    print(f"[PROBE][REJECT] Bad OHLCV values: {ohlcv}")
                left = probe + pd.Timedelta(minutes=1)
                continue

            earliest_found = ts
            right = probe

        except Exception as e:
            if verbose:
                print(f"[PROBE][PARSE_ERROR] Failed to parse result: {e}")
            left = probe + pd.Timedelta(minutes=1)
            continue

        if (right - left) < pd.Timedelta(minutes=2):
            break

    return earliest_found

def scan_missing_for_pair(exchange, symbol, start, end, engine, chunk_size_days=7, verbose=False):
    chunk_size = timedelta(days=chunk_size_days)
    current = start
    all_gaps = []
    if verbose:
        print(f"[INIT_SCAN][SCAN_BEGIN] {exchange} {symbol}: scanning from {start} to {end}")
    while current < end:
        chunk_end = min(current + chunk_size, end)
        if verbose:
            print(f"[INIT_SCAN][CHUNK_SCAN] {exchange} {symbol}: chunk {current} → {chunk_end}")
        try:
            with engine.connect() as conn:
                df = pd.read_sql(
                    sqlalchemy.text("""
                        SELECT timestamp
                        FROM ohlcv
                        WHERE exchange = :exchange
                          AND symbol = :symbol
                          AND timestamp >= :start
                          AND timestamp < :end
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
                print(f"[INIT_SCAN][CHUNK_ERROR] {exchange} {symbol} {current} → {chunk_end} — {e}")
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
                if gap_end < end - timedelta(minutes=90):
                    all_gaps.append((gap_start, gap_end))
                gap_start = ts
                prev = ts
        if gap_start is not None and prev is not None:
            gap_end = prev + timedelta(minutes=1)
            if gap_end < end - timedelta(minutes=90):
                all_gaps.append((gap_start, gap_end))
        current = chunk_end

    if all_gaps:
        df_out = pd.DataFrame([{
            "exchange": exchange,
            "symbol": symbol,
            "gap_start": _ts(g0).replace(second=0, microsecond=0),
            "gap_end": _ts(g1).replace(second=0, microsecond=0),
            "timeframe": "1m",
            "source": "init_gap_scan",
            "notes": None
        } for g0, g1 in all_gaps])
        upsert_df(df_out, "missing_chunks_historical", engine,
                  conflict_cols=["exchange", "symbol", "timeframe", "gap_start", "gap_end"])
        if verbose:
            print(f"[INIT_SCAN][BATCH_WRITE] {exchange} {symbol}: {len(df_out)} gaps")
    if verbose:
        print(f"[INIT_SCAN][DONE] {exchange} {symbol}: {len(all_gaps)} gaps logged.")

def safe_probe_and_scan(exchange, symbol, config, engine, lookback_start, lookback_end, chunk_size_days, force, verbose, scraper_id):
    ex_conf = config["exchanges"][exchange]
    fetch_limit = ex_conf.get("fetch_limit", 1000)
    rate_limit = ex_conf.get("rate_limit_per_sec", 1)
    ex = get_ccxt_exchange(exchange, config, symbol)

    with engine.begin() as conn:
        row = conn.execute(
            sqlalchemy.text("""
                SELECT earliest_timestamp FROM scraper_config
                WHERE exchange = :exchange AND symbol = :symbol
                LIMIT 1
            """), {"exchange": exchange, "symbol": symbol}
        ).fetchone()
        existing = row[0] if row and row[0] else None

    if force or not existing:
        found = probe_earliest_candle(
            ex, symbol, TIMEFRAME, lookback_start, lookback_end, fetch_limit, rate_limit, verbose=verbose
        )
        if found is not None:
            with engine.begin() as conn:
                conn.execute(
                    sqlalchemy.text("""
                        UPDATE scraper_config
                        SET earliest_timestamp = :earliest
                        WHERE exchange = :exchange AND symbol = :symbol
                    """),
                    {"earliest": found, "exchange": exchange, "symbol": symbol}
                )
            if verbose:
                print(f"[PROBE][OK] {exchange} {symbol}: earliest {found}")
            earliest = found
        else:
            print(f"[PROBE][FAIL] {exchange} {symbol}: no data found in range")
            return
    else:
        earliest = pd.Timestamp(existing).tz_convert("UTC") if pd.Timestamp(existing).tzinfo else pd.Timestamp(existing).tz_localize("UTC")
        if verbose:
            print(f"[PROBE][SKIP] {exchange} {symbol}: already set to {existing}")

    now = _ts(datetime.now(timezone.utc)).floor("min")
    scan_missing_for_pair(exchange, symbol, earliest, now, engine, chunk_size_days=chunk_size_days, verbose=verbose)

    # ✅ Sanitize/merge overlapping or outdated gaps immediately
    coalesce_missing_gaps(engine, table="missing_chunks_historical", scraper_id=scraper_id, verbose=verbose)
    split_large_gaps_into_chunks(engine, table="missing_chunks_historical", chunk_minutes=6000, verbose=verbose)

def main():
    args = parse_args()
    engine = get_engine()
    config = load_config(args.scraper_id)
    assignments = config["scraper_assignments"].get(str(args.scraper_id), [])
    lookback_end = pd.Timestamp.now(tz="UTC").floor("min")
    lookback_start = lookback_end - pd.Timedelta(days=args.lookback_days)

    if not assignments:
        print(f"[PROBE] No assignments found for scraper_id={args.scraper_id}")
        return

    with ThreadPoolExecutor(max_workers=args.max_workers) as pool:
        futures = [
            pool.submit(
                safe_probe_and_scan,
                exchange,
                symbol,
                config,
                engine,
                lookback_start,
                lookback_end,
                args.chunk_size_days,
                args.force,
                args.verbose,
                args.scraper_id
            )
            for exchange, symbol in assignments
        ]

        with tqdm(total=len(futures), desc="Probe+GapScan Progress", disable=not args.verbose) as pbar:
            for f in as_completed(futures):
                try:
                    f.result(timeout=args.timeout)
                except Exception as e:
                    print(f"[PROBE][THREAD_ERROR] {e}")
                    traceback.print_exc()
                pbar.update(1)

if __name__ == "__main__":
    main()
