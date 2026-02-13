import argparse
from datetime import datetime, timedelta, timezone
import sqlalchemy
import pandas as pd

from utils.db_utils import get_engine
from utils.config_utils import load_config
from utils.data_fetch_utils import _ts, log_missing_chunk_live, log_missing_chunk_historical

def scan_gaps(scraper_id, minutes_back, mode, verbose=False):
    assert mode in ("live", "historical"), "Invalid mode"
    config = load_config()
    end_time = datetime.now(timezone.utc)
    start_time = end_time - timedelta(minutes=minutes_back)
    chunk_size = timedelta(days=7)
    max_gap_span = timedelta(minutes=6000)
    max_coalesce_gap = timedelta(minutes=6000)

    engine = get_engine()
    assignments = config.get("scraper_assignments", {}).get(str(scraper_id), [])

    et = pd.read_sql(
        sqlalchemy.text("""
            SELECT exchange, symbol, earliest_timestamp
            FROM scraper_config
            WHERE scraper_id = :scraper_id
              AND earliest_timestamp IS NOT NULL
        """),
        engine,
        params={"scraper_id": scraper_id}
    )
    earliest_map = {
        (row.exchange, row.symbol): row.earliest_timestamp
        for row in et.itertuples()
    }

    if verbose:
        print(f"[TEMPLOG][SCAN_START] scraper_id={scraper_id}, {len(assignments)} pairs, mode={mode}")

    log_fn = log_missing_chunk_historical if mode == "historical" else log_missing_chunk_live
    gap_table = f"missing_chunks_{mode}"

    for ex, sym in assignments:
        earliest = earliest_map.get((ex, sym))
        current = max(start_time, earliest) if earliest else start_time

        while current < end_time:
            chunk_end = min(current + chunk_size, end_time)
            if earliest and chunk_end <= earliest:
                current = chunk_end
                continue

            if verbose:
                print(f"[TEMPLOG][CHUNK] Scanning {ex} {sym} from {current} to {chunk_end}")

            params = (str(ex), str(sym), pd.Timestamp(current), pd.Timestamp(chunk_end))
            df = pd.read_sql("""
                SELECT timestamp
                FROM ohlcv
                WHERE exchange = %s
                  AND symbol = %s
                  AND timestamp >= %s
                  AND timestamp <= %s
                ORDER BY timestamp
            """, engine, params=params)

            if df.empty:
                if verbose:
                    print(f"[TEMPLOG][EMPTY] No data found for {ex} {sym} {current} to {chunk_end}")
                if chunk_end < end_time - timedelta(minutes=90):
                    _log_gap_segmented(
                        engine, ex, sym,
                        current, chunk_end,
                        log_fn, gap_table,
                        max_gap_span, mode, verbose
                    )
                current = chunk_end
                continue

            timestamps = pd.to_datetime(df["timestamp"], utc=True)
            full_range = pd.date_range(start=current, end=chunk_end, freq="1min", tz="UTC")
            missing = full_range.difference(timestamps)

            # --- Loose coalesce of missing minutes
            coalesced = []
            gap_start = None
            prev = None

            for ts in missing:
                if gap_start is None:
                    gap_start = ts
                elif ts - prev <= max_coalesce_gap:
                    pass
                else:
                    coalesced.append((gap_start, prev + timedelta(minutes=1)))
                    gap_start = ts
                prev = ts

            if gap_start is not None:
                coalesced.append((gap_start, prev + timedelta(minutes=1)))

            for gap_start, gap_end in coalesced:
                if gap_end < end_time - timedelta(minutes=90):
                    _log_gap_segmented(
                        engine, ex, sym,
                        gap_start, gap_end,
                        log_fn, gap_table,
                        max_gap_span, mode, verbose
                    )

            current = chunk_end

def _log_gap_segmented(engine, ex, sym, gap_start, gap_end, log_fn, gap_table, max_gap_span, mode, verbose):
    """
    Logs a gap, split into ≤max_gap_span segments, but skips any that overlap existing gaps.
    """
    start = _ts(gap_start).replace(second=0, microsecond=0)
    end = _ts(gap_end).replace(second=0, microsecond=0)

    while start < end:
        segment_end = min(start + max_gap_span, end)

        # True overlap detection
        with engine.connect() as conn:
            overlapping = conn.execute(sqlalchemy.text(f"""
                SELECT 1 FROM {gap_table}
                WHERE exchange = :exchange AND symbol = :symbol
                  AND gap_end > :start AND gap_start < :end
            """), {
                "exchange": ex,
                "symbol": sym,
                "start": _ts(start),
                "end": _ts(segment_end),
            }).fetchone()

        if not overlapping:
            log_fn(
                exchange=ex,
                symbol=sym,
                gap_start=_ts(start),
                gap_end=_ts(segment_end),
                timeframe="1m",
                source="gap_scan" if mode == "historical" else None,
            )
            if verbose:
                print(f"[TEMPLOG][WRITE] Logged gap {start} → {segment_end} for {ex} {sym}")
        else:
            if verbose:
                print(f"[TEMPLOG][SKIP_OVERLAP] Skipped {start} → {segment_end} for {ex} {sym}")

        start = segment_end

if __name__ == "__main__":
    parser = argparse.ArgumentParser()
    parser.add_argument("--scraper_id", type=int, required=True)
    parser.add_argument("--minutes_back", type=int, required=True)
    parser.add_argument("--mode", choices=["live", "historical"], required=True)
    parser.add_argument("--verbose", action="store_true")
    args = parser.parse_args()

    scan_gaps(
        scraper_id=args.scraper_id,
        minutes_back=args.minutes_back,
        mode=args.mode,
        verbose=args.verbose
    )
