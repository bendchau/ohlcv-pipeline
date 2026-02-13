import argparse
import pandas as pd
import sqlalchemy
from datetime import datetime, timedelta, timezone

from utils.db_utils import get_engine, read_df_from_sql, upsert_df
from utils.config_utils import load_config
from utils.data_fetch_utils import _ts

def get_fill_percentage(engine, exchange, symbol, start_ts, end_ts, chunk_size_days=7):
    chunk_size = timedelta(days=chunk_size_days)
    ts = start_ts
    actual = 0
    expected = 0

    while ts < end_ts:
        chunk_end = min(ts + chunk_size, end_ts)

        query = sqlalchemy.text("""
            SELECT COUNT(*) FROM ohlcv
            WHERE exchange = :exchange AND symbol = :symbol
              AND timeframe = '1m'
              AND timestamp >= :start AND timestamp < :end
        """)

        with engine.begin() as conn:
            result = conn.execute(query, {
                "exchange": exchange,
                "symbol": symbol,
                "start": ts,
                "end": chunk_end
            }).scalar()

        actual += result
        expected += int((chunk_end - ts).total_seconds() // 60)
        ts = chunk_end

    fill_pct = actual / expected if expected > 0 else None
    return actual, expected, fill_pct

def main(min_fill_pct=None, chunk_size_days=7, verbose=False, write_to_db=False):
    config = load_config()
    engine = get_engine()
    now = datetime.now(timezone.utc)

    query = sqlalchemy.text("""
        SELECT exchange, symbol, earliest_timestamp
        FROM scraper_config
        WHERE scraper_id >= 0 AND earliest_timestamp IS NOT NULL
    """)
    df = pd.read_sql(query, engine)

    results = []
    for _, row in df.iterrows():
        exchange = row["exchange"]
        symbol = row["symbol"]
        start_ts = _ts(row["earliest_timestamp"])
        end_ts = now

        actual, expected, fill_pct = get_fill_percentage(
            engine, exchange, symbol, start_ts, end_ts, chunk_size_days
        )

        if min_fill_pct is None or (fill_pct is not None and fill_pct < min_fill_pct):
            results.append({
                "exchange": exchange,
                "symbol": symbol,
                "earliest": start_ts,
                "actual_rows": actual,
                "expected_rows": expected,
                "fill_pct": round(fill_pct * 100, 2) if fill_pct is not None else None,
                "audit_ts": now
            })

        if verbose:
            pct_str = f"{round(fill_pct * 100, 2):.2f}%" if fill_pct is not None else "N/A"
            print(f"[{exchange}][{symbol}] {actual}/{expected} rows — {pct_str}")

    results_df = pd.DataFrame(results)
    results_df = results_df.sort_values(by="fill_pct", ascending=True)

    print("\n=== Fill % Summary ===")
    print(results_df.to_string(index=False))

    if write_to_db and not results_df.empty:
        upsert_df(
            df=results_df,
            table_name="ohlcv_fill_status",
            engine=engine,
            conflict_cols=["exchange", "symbol", "audit_ts"]
        )
        print(f"\n✅ {len(results_df)} audit rows written to ohlcv_fill_status")

if __name__ == "__main__":
    parser = argparse.ArgumentParser(description="Verify OHLCV fill percentage per exchange/symbol")
    parser.add_argument("--min_fill_pct", type=float, default=None, help="Only show symbols below this %")
    parser.add_argument("--chunk_size_days", type=int, default=7, help="Chunk size for pagination")
    parser.add_argument("--verbose", action="store_true", help="Print progress per symbol")
    parser.add_argument("--write-to-db", action="store_true", help="Write results to ohlcv_fill_status")
    args = parser.parse_args()

    main(
        min_fill_pct=args.min_fill_pct,
        chunk_size_days=args.chunk_size_days,
        verbose=args.verbose,
        write_to_db=args.write_to_db
    )
