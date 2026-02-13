import time
import logging
import pandas as pd
import sqlalchemy
import multiprocessing as _mp
from utils.db_utils import get_engine, upsert_df, TABLE_UNIQUE_CONSTRAINTS
from threading import Lock
from collections import defaultdict
from datetime import timedelta
import math
import ccxt
from filelock import FileLock
import os

logger = logging.getLogger(__name__)

# ---------------------------------------------------------------------------
# Timestamp Normalization Helper
# ---------------------------------------------------------------------------

def _ts(x):
    """Return a UTC pandas-Timestamp floored to the nearest minute."""
    if isinstance(x, (int, float)):
        return pd.to_datetime(int(x), unit="ms", utc=True).floor("min")
    return pd.to_datetime(x, utc=True).floor("min")


# ---------------------------------------------------------------------------
# Retry & Resolution Helpers
# ---------------------------------------------------------------------------

def mark_gap_resolved(engine, table, exchange, symbol, gap_start, gap_end):
    gap_start = _ts(gap_start)
    gap_end = _ts(gap_end)
    with engine.begin() as conn:
        result = conn.execute(
            sqlalchemy.text(f"""
                UPDATE {table}
                SET resolution_status = 'resolved',
                    resolved_at = NOW()
                WHERE exchange = :exchange
                  AND symbol = :symbol
                  AND gap_start = :gap_start
                  AND gap_end = :gap_end
            """),
            {
                "exchange": exchange,
                "symbol": symbol,
                "gap_start": gap_start,
                "gap_end": gap_end
            }
        )
        rowcount = result.rowcount
        if rowcount == 0:
            logger.warning("[mark_gap_resolved] Failed to update: %s %s [%s → %s]", exchange, symbol, gap_start, gap_end)
        return rowcount


def increment_retry_count(engine, table, exchange, symbol, gap_start, gap_end):
    gap_start = _ts(gap_start)
    gap_end = _ts(gap_end)
    with engine.begin() as conn:
        result = conn.execute(
            sqlalchemy.text(f"""
                UPDATE {table}
                SET retry_count = COALESCE(retry_count, 0) + 1
                WHERE exchange = :exchange
                  AND symbol = :symbol
                  AND gap_start = :gap_start
                  AND gap_end = :gap_end
            """),
            {"exchange": exchange, "symbol": symbol, "gap_start": gap_start, "gap_end": gap_end}
        )
    logger.debug("Retry incremented for %s %s [%s to %s] (%d rows)", exchange, symbol, gap_start, gap_end, result.rowcount)


def mark_gap_abandoned(engine, table, exchange, symbol, gap_start, gap_end):
    gap_start = _ts(gap_start)
    gap_end = _ts(gap_end)
    with engine.begin() as conn:
        conn.execute(
            sqlalchemy.text(f"""
                UPDATE {table}
                SET resolution_status = 'abandoned'
                WHERE exchange = :exchange
                  AND symbol = :symbol
                  AND gap_start = :gap_start
                  AND gap_end = :gap_end
            """),
            {"exchange": exchange, "symbol": symbol, "gap_start": gap_start, "gap_end": gap_end}
        )


def mark_gap_unrecoverable(engine, table, exchange, symbol, gap_start, gap_end):
    gap_start = _ts(gap_start)
    gap_end = _ts(gap_end)
    with engine.begin() as conn:
        conn.execute(
            sqlalchemy.text(f"""
                UPDATE {table}
                SET resolution_status = 'unrecoverable'
                WHERE exchange = :exchange
                  AND symbol = :symbol
                  AND gap_start = :gap_start
                  AND gap_end = :gap_end
            """),
            {"exchange": exchange, "symbol": symbol, "gap_start": gap_start, "gap_end": gap_end}
        )


# ---------------------------------------------------------------------------
# Rate-limit Helper
# ---------------------------------------------------------------------------

def get_max_threads(default_per_cpu: int = 5) -> int:
    return max(1, _mp.cpu_count() * default_per_cpu)


# ---------------------------------------------------------------------------
# Gap Logging (with UPSERT for deduplication)
# ---------------------------------------------------------------------------

def log_missing_chunk_live(exchange, symbol, gap_start, gap_end, timeframe, source=None, notes=None, engine=None):
    engine = engine or get_engine()
    gap_start = _ts(pd.Timestamp(gap_start).replace(second=0, microsecond=0))
    gap_end = _ts(pd.Timestamp(gap_end).replace(second=0, microsecond=0))

    df = pd.DataFrame([{
        "exchange": exchange,
        "symbol": symbol,
        "gap_start": gap_start,
        "gap_end": gap_end,
        "timeframe": timeframe,
        "notes": notes,
        "source": source,
    }])
    upsert_df(df, "missing_chunks_live", engine=engine)


def log_missing_chunk_historical(exchange, symbol, gap_start, gap_end, timeframe, source=None, notes=None, engine=None):
    engine = engine or get_engine()
    gap_start = _ts(pd.Timestamp(gap_start).replace(second=0, microsecond=0))
    gap_end = _ts(pd.Timestamp(gap_end).replace(second=0, microsecond=0))

    df = pd.DataFrame([{
        "exchange": exchange,
        "symbol": symbol,
        "gap_start": gap_start,
        "gap_end": gap_end,
        "timeframe": timeframe,
        "source": source,
        "notes": notes,
    }])
    upsert_df(df, "missing_chunks_historical", engine=engine)


# ---------------------------------------------------------------------------
# OHLCV Fetcher (Live)
# ---------------------------------------------------------------------------

_last_call_time = defaultdict(lambda: 0.0)
_rate_locks = defaultdict(Lock)

def fetch_and_validate_ohlcv(
    ex,
    symbol,
    start_time,
    end_time,
    fetch_limit=1000,
    rate_limit_per_sec=None,
    max_retries=3,
    verbose=False,
):
    current = int(pd.Timestamp(start_time).timestamp() * 1000)
    end_ms = int(pd.Timestamp(end_time).timestamp() * 1000)
    all_data = []
    min_sleep = 1.0 / rate_limit_per_sec if rate_limit_per_sec else 1
    page_num = 0

    while current < end_ms:
        success = False
        for attempt in range(1, max_retries + 1):
            try:
                if rate_limit_per_sec:
                    with _rate_locks[ex.id]:
                        now = time.time()
                        wait = min_sleep - (now - _last_call_time[ex.id])
                        if wait > 0:
                            time.sleep(wait)
                        _last_call_time[ex.id] = time.time()

                if verbose:
                    print(f"[FETCH][{symbol}] Page {page_num} since={pd.to_datetime(current, unit='ms')} (Attempt {attempt})")
                start_t = time.time()
                data = ex.fetch_ohlcv(symbol, timeframe="1m", since=current, limit=fetch_limit)
                if verbose:
                    print(f"[PROBE][RAW] Response for {symbol}: {data}")

                if not data:
                    if verbose:
                        print(f"[FETCH][{symbol}] Empty response. Breaking.")
                    break

                data = [d for d in data if current <= d[0] < end_ms]
                if not data:
                    if verbose:
                        print(f"[FETCH][{symbol}] All data outside target range. Breaking.")
                    break

                all_data.extend(data)
                next_ts = data[-1][0]
                if next_ts == current:
                    if verbose:
                        print(f"[FETCH][{symbol}] Stuck pagination at {pd.to_datetime(current, unit='ms')}")
                    break

                current = next_ts + 60000
                elapsed = time.time() - start_t
                if min_sleep > elapsed:
                    time.sleep(min_sleep - elapsed)

                success = True
                page_num += 1
                break

            except Exception as e:
                if verbose:
                    print(f"[FETCH][{symbol}] Fetch failed (attempt {attempt}): {e}")
                if attempt == max_retries and verbose:
                    print(f"[FETCH][{symbol}] Max retries reached at {pd.to_datetime(current, unit='ms')}")

        if not success:
            if verbose:
                print(f"[FETCH][{symbol}] Unrecoverable fetch failure, skipping remainder.")
            break

    df = pd.DataFrame(all_data, columns=["timestamp", "open", "high", "low", "close", "volume"])
    df["timestamp"] = pd.to_datetime(df["timestamp"], unit="ms", utc=True).dt.floor("min")
    return df


# ---------------------------------------------------------------------------
# Shared OHLCV Pagination
# ---------------------------------------------------------------------------

def fetch_gap_in_chunks(
    ex,
    symbol,
    start_time,
    end_time,
    fetch_limit=1000,
    rate_limit_per_sec=None,
    max_retries=3,
    verbose=False,
):
    current = int(pd.Timestamp(start_time).timestamp() * 1000)
    end_ms = int(pd.Timestamp(end_time).timestamp() * 1000)
    all_data = []
    min_sleep = 1.0 / rate_limit_per_sec if rate_limit_per_sec else 1
    page = 0

    while current < end_ms:
        success = False
        for attempt in range(1, max_retries + 1):
            try:
                if rate_limit_per_sec:
                    with _rate_locks[ex.id]:
                        now = time.time()
                        wait = min_sleep - (now - _last_call_time[ex.id])
                        if wait > 0:
                            time.sleep(wait)
                        _last_call_time[ex.id] = time.time()

                if verbose:
                    print(f"[CHUNK][{symbol}] Page {page} since={pd.to_datetime(current, unit='ms')} (Attempt {attempt})")

                data = ex.fetch_ohlcv(symbol, timeframe="1m", since=current, limit=fetch_limit)

                if not data:
                    if verbose:
                        print(f"[CHUNK][{symbol}] Empty fetch. Ending.")
                    return pd.DataFrame(all_data, columns=["timestamp", "open", "high", "low", "close", "volume"])

                data = [d for d in data if current <= d[0] < end_ms]
                if not data:
                    if verbose:
                        print(f"[CHUNK][{symbol}] All data out-of-range. Ending.")
                    return pd.DataFrame(all_data, columns=["timestamp", "open", "high", "low", "close", "volume"])

                all_data.extend(data)

                next_ts = data[-1][0]
                if next_ts == current:
                    if verbose:
                        print(f"[CHUNK][{symbol}] Stuck at {pd.to_datetime(current, unit='ms')} (pagination halt)")
                    return pd.DataFrame(all_data, columns=["timestamp", "open", "high", "low", "close", "volume"])

                current = next_ts + 60000  # advance by 1m
                success = True
                page += 1
                break

            except Exception as e:
                if verbose:
                    print(f"[CHUNK][{symbol}] Fetch failed on attempt {attempt}: {e}")
                if attempt == max_retries and verbose:
                    print(f"[CHUNK][{symbol}] Max retries reached — giving up.")

        if not success:
            break

    df = pd.DataFrame(all_data, columns=["timestamp", "open", "high", "low", "close", "volume"])
    df["timestamp"] = df["timestamp"].map(_ts)
    return df


# ---------------------------------------------------------------------------
# Gap Coalescing Logic
# ---------------------------------------------------------------------------

def coalesce_missing_gaps(engine, table="missing_chunks_historical", scraper_id=None, verbose=False):
    from datetime import timedelta
    from utils.db_utils import upsert_df, TABLE_UNIQUE_CONSTRAINTS

    if verbose:
        print(f"[coalesce] Starting safe gap coalescing for: {table}")

    # Step 1: Pull unique (exchange, symbol) pairs for this scraper
    with engine.begin() as conn:
        if scraper_id is not None:
            symbol_rows = conn.execute(sqlalchemy.text(f"""
                SELECT DISTINCT mch.exchange, mch.symbol
                FROM {table} mch
                JOIN scraper_config sc ON mch.exchange = sc.exchange AND mch.symbol = sc.symbol
                WHERE sc.scraper_id = :scraper_id
            """), {"scraper_id": scraper_id}).fetchall()
        else:
            symbol_rows = conn.execute(sqlalchemy.text(f"""
                SELECT DISTINCT exchange, symbol FROM {table}
            """)).fetchall()

    if not symbol_rows:
        if verbose:
            print("[coalesce] No symbols to process.")
        return

    # Step 2: Load earliest timestamp per symbol
    with engine.begin() as conn:
        earliest_df = pd.read_sql("""
            SELECT exchange, symbol, earliest_timestamp
            FROM scraper_config
            WHERE earliest_timestamp IS NOT NULL
        """, conn)
    earliest_map = {
        (row["exchange"], row["symbol"]): row["earliest_timestamp"] for _, row in earliest_df.iterrows()
    }

    total_upserted = 0
    for exchange, symbol in symbol_rows:
        with engine.begin() as conn:
            df = pd.read_sql(sqlalchemy.text(f"""
                SELECT * FROM {table}
                WHERE exchange = :exchange AND symbol = :symbol
                  AND (resolution_status IS NULL OR resolution_status = 'unresolved')
            """), conn, params={"exchange": exchange, "symbol": symbol})

        if df.empty:
            continue

        df["gap_start"] = pd.to_datetime(df["gap_start"], utc=True)
        df["gap_end"] = pd.to_datetime(df["gap_end"], utc=True)

        # Sanitize + skip invalid
        rows = []
        earliest = earliest_map.get((exchange, symbol))
        for _, row in df.iterrows():
            start = row["gap_start"]
            end = row["gap_end"]
            if earliest and start < earliest:
                start = earliest
            if start >= end or (end - start) > timedelta(days=7):
                continue
            row["gap_start"] = start
            rows.append(row)

        if not rows:
            continue

        rows = sorted(rows, key=lambda r: r["gap_start"])
        coalesced = []
        current_start = None
        current_end = None
        template = None

        for row in rows:
            start, end = row["gap_start"], row["gap_end"]
            if current_start is None:
                current_start = start
                current_end = end
                template = row
            elif start <= current_end:
                current_end = max(current_end, end)
            else:
                coalesced.append({
                    "exchange": exchange,
                    "symbol": symbol,
                    "gap_start": current_start,
                    "gap_end": current_end,
                    "timeframe": template["timeframe"],
                    "source": template.get("source"),
                    "notes": (template.get("notes") or "") + " | coalesced",
                    "resolution_status": None,
                    "retry_count": 0,
                })
                current_start = start
                current_end = end
                template = row

        if current_start:
            coalesced.append({
                "exchange": exchange,
                "symbol": symbol,
                "gap_start": current_start,
                "gap_end": current_end,
                "timeframe": template["timeframe"],
                "source": template.get("source"),
                "notes": (template.get("notes") or "") + " | coalesced",
                "resolution_status": None,
                "retry_count": 0,
            })

        if not coalesced:
            continue

        out_df = pd.DataFrame(coalesced)
        upsert_df(out_df, table, engine=engine, conflict_cols=TABLE_UNIQUE_CONSTRAINTS[table])
        total_upserted += len(out_df)

        # Step 3: Delete old raw rows just for this symbol
        with engine.begin() as conn:
            conn.execute(sqlalchemy.text(f"""
                DELETE FROM {table}
                WHERE exchange = :exchange AND symbol = :symbol
                  AND (resolution_status IS NULL OR resolution_status = 'unresolved')
            """), {"exchange": exchange, "symbol": symbol})

        if verbose:
            print(f"[coalesce] → {exchange} {symbol}: {len(out_df)} coalesced gaps written.")

    if verbose:
        print(f"[coalesce] ✅ Done. {total_upserted} coalesced gaps written across all symbols.")


# ---------------------------------------------------------------------------
# Fill Percentage Helper (New Standard Healing Logic)
# ---------------------------------------------------------------------------

def calculate_fill_pct(engine, table, exchange, symbol, gap_start, gap_end, timeframe="1m"):
    """
    Calculate what % of a gap has been filled in the ohlcv table.
    - expected = total minutes between gap_start and gap_end (ceiled)
    - actual = count of rows in ohlcv for that exchange/symbol/timeframe in range
    """
    gap_start = _ts(gap_start)
    gap_end = _ts(gap_end)
    expected_rows = math.ceil((gap_end - gap_start).total_seconds() / 60)

    with engine.begin() as conn:
        result = conn.execute(sqlalchemy.text("""
            SELECT COUNT(*) FROM ohlcv
            WHERE exchange = :exchange
              AND symbol = :symbol
              AND timeframe = :timeframe
              AND timestamp >= :gap_start
              AND timestamp < :gap_end
        """), {
            "exchange": exchange,
            "symbol": symbol,
            "timeframe": timeframe,
            "gap_start": gap_start,
            "gap_end": gap_end
        })
        actual_rows = result.scalar() or 0

    fill_pct = actual_rows / expected_rows if expected_rows > 0 else 0
    return fill_pct, actual_rows, expected_rows


def get_ccxt_exchange(exchange_name, config, symbol=None):
    ex_cfg = config["exchanges"].get(exchange_name)
    if ex_cfg is None:
        raise ValueError(f"Exchange {exchange_name} not found in config.")

    creds = {}
    if symbol:
        creds = ex_cfg.get("credentials_by_symbol", {}).get(symbol, {})
    ccxt_kwargs = {"enableRateLimit": True}
    if creds.get("api_key"):
        ccxt_kwargs["apiKey"] = creds["api_key"]
    if creds.get("api_secret"):
        ccxt_kwargs["secret"] = creds["api_secret"]
    if creds.get("passphrase"):
        ccxt_kwargs["password"] = creds["passphrase"]
    return getattr(ccxt, exchange_name)(ccxt_kwargs)

def split_large_gaps_into_chunks(engine, table="missing_chunks_historical", chunk_minutes=6000, max_threads=None, verbose=True):
    """
    Splits unresolved gaps longer than `chunk_minutes` into smaller chunks in parallel by symbol.
    Only deletes original gaps after all chunks for a symbol are successfully inserted.
    """
    import pandas as pd
    from concurrent.futures import ThreadPoolExecutor, as_completed
    from collections import defaultdict

    if verbose:
        print(f"[split] Scanning for large gaps in {table}...")

    with engine.begin() as conn:
        result = conn.execute(sqlalchemy.text(f"""
            SELECT * FROM {table}
            WHERE (resolution_status IS NULL OR resolution_status = 'unresolved')
              AND EXTRACT(EPOCH FROM gap_end - gap_start)/60 > :min_len
        """), {"min_len": chunk_minutes})
        columns = result.keys()
        rows = [dict(zip(columns, row)) for row in result.fetchall()]

    if not rows:
        if verbose:
            print(f"[split] No large gaps to split in {table}")
        return

    if verbose:
        print(f"[split] Found {len(rows)} large gaps to split")

    # Group gaps by (exchange, symbol)
    grouped = defaultdict(list)
    for row in rows:
        grouped[(row["exchange"], row["symbol"])].append(row)

    # Fetch failed intervals once (per-thread safe since it's read-only)
    failed_intervals = defaultdict(list)
    with engine.begin() as conn:
        result = conn.execute(sqlalchemy.text(f"""
            SELECT exchange, symbol, gap_start, gap_end FROM {table}
            WHERE resolution_status IN ('abandoned', 'unrecoverable')
        """))
        for row in result.fetchall():
            failed_intervals[(row.exchange, row.symbol)].append((row.gap_start, row.gap_end))

    def overlaps_failed_chunk(exchange, symbol, start, end):
        for fstart, fend in failed_intervals.get((exchange, symbol), []):
            if not (end <= fstart or start >= fend):  # overlap check
                return True
        return False

    def process_symbol_chunks(exchange, symbol, gaps):
        buffer = []
        batch_size = 1000
        inserted = 0

        for row in gaps:
            gap_start = _ts(row["gap_start"])
            gap_end = _ts(row["gap_end"])
            current = gap_start

            while current < gap_end:
                next_chunk = min(current + pd.Timedelta(minutes=chunk_minutes), gap_end)
                if overlaps_failed_chunk(exchange, symbol, current, next_chunk):
                    if verbose:
                        print(f"[split][{exchange} {symbol}] ⏭ Skipping known-failed chunk: {current} → {next_chunk}")
                    current = next_chunk
                    continue
                buffer.append({
                    "exchange": exchange,
                    "symbol": symbol,
                    "gap_start": _ts(current),
                    "gap_end": _ts(next_chunk),
                    "timeframe": row["timeframe"],
                    "resolution_status": None,
                    "retry_count": 0,
                    "notes": (row.get("notes") or "") + " | split",
                    "source": row.get("source")
                })
                current = next_chunk

                if len(buffer) >= batch_size:
                    df = pd.DataFrame(buffer)
                    upsert_df(df, table, engine=engine, conflict_cols=TABLE_UNIQUE_CONSTRAINTS[table])
                    inserted += len(df)
                    buffer.clear()

        # Final flush
        if buffer:
            df = pd.DataFrame(buffer)
            upsert_df(df, table, engine=engine, conflict_cols=TABLE_UNIQUE_CONSTRAINTS[table])
            inserted += len(df)

        # Delete original large gaps *only if* chunking succeeded
        if inserted > 0:
            with engine.begin() as conn:
                for row in gaps:
                    conn.execute(sqlalchemy.text(f"""
                        DELETE FROM {table}
                        WHERE exchange = :exchange
                          AND symbol = :symbol
                          AND gap_start = :gap_start
                          AND gap_end = :gap_end
                    """), {
                        "exchange": row["exchange"],
                        "symbol": row["symbol"],
                        "gap_start": _ts(row["gap_start"]),
                        "gap_end": _ts(row["gap_end"])
                    })

        return (exchange, symbol, inserted)

    if verbose:
        print(f"[split] Beginning parallel chunking...")

    max_threads = max_threads or get_max_threads()
    with ThreadPoolExecutor(max_workers=max_threads) as pool:
        futures = {
            pool.submit(process_symbol_chunks, exchange, symbol, gaps): (exchange, symbol)
            for (exchange, symbol), gaps in grouped.items()
        }

        total_inserted = 0
        for future in as_completed(futures):
            exchange, symbol = futures[future]
            try:
                _, _, count = future.result()
                total_inserted += count
                if verbose:
                    print(f"[split][{exchange} {symbol}] ✅ Inserted {count} chunked gaps")
            except Exception as e:
                print(f"[split][{exchange} {symbol}] ❌ Error during chunking: {e}")

    if verbose:
        print(f"[split] ✅ All done. Total {total_inserted} chunked gaps inserted into {table}")

# ------------------------------------------------------------------------------
# Symbol-Level Locking (Live Mode Only)
# ------------------------------------------------------------------------------


LOCK_DIR = "/tmp/cex_locks"
os.makedirs(LOCK_DIR, exist_ok=True)

def get_lock_path(exchange, symbol):
    safe = f"{exchange.replace('/', '_')}__{symbol.replace('/', '_')}"
    return os.path.join(LOCK_DIR, f"{safe}.lock")

def with_symbol_lock(exchange, symbol, func, timeout=0, *args, **kwargs):
    """Executes func under a file lock per (exchange, symbol)."""
    lock_path = get_lock_path(exchange, symbol)
    with FileLock(lock_path, timeout=timeout):
        return func(*args, **kwargs)
