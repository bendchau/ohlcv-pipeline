import argparse
import pandas as pd
import ccxt
from datetime import datetime, timedelta
from sqlalchemy import text

from utils.db_utils import get_engine
from utils.data_fetch_utils import log_missing_chunk_historical

def check_missing_intervals(df, expected_interval_minutes=1):
    df = df.sort_values("timestamp")
    df["timestamp"] = pd.to_datetime(df["timestamp"])
    df["diff"] = df["timestamp"].diff().dt.total_seconds().div(60)
    gaps = df[df["diff"] > expected_interval_minutes]
    missing = []
    for _, row in gaps.iterrows():
        start_time = row["timestamp"] - pd.Timedelta(minutes=row["diff"])
        end_time = row["timestamp"]
        missing.append((start_time, end_time))
    return missing

def check_duplicates(df, exchange, symbol, timeframe):
    df["exchange"] = exchange
    df["symbol"] = symbol
    df["timeframe"] = timeframe
    return df[df.duplicated(["timestamp", "exchange", "symbol", "timeframe"])]

def fetch_online_gap(exchange_id, symbol, start, end, timeframe="1m"):
    try:
        cls = getattr(ccxt, exchange_id)
        ex = cls({'enableRateLimit': True})
        since_ms = int(start.timestamp() * 1000)
        limit = int((end - start).total_seconds() // 60)

        print(f"[live_fetch] Trying fetch_ohlcv({symbol}) from {start} to {end} (limit={limit})")

        candles = ex.fetch_ohlcv(symbol, timeframe=timeframe, since=since_ms, limit=limit)
        if candles:
            print(f"[live_fetch] ✅ {len(candles)} candles returned")
        else:
            print(f"[live_fetch] ⚠ Empty result — gap may be unfillable")
    except Exception as e:
        print(f"[live_fetch] ❌ Fetch error: {type(e).__name__} – {e}")

def test_manual_gaps(exchange_id, symbol, timeframe="1m"):
    now = pd.Timestamp.now(tz="UTC")

    print(f"⏳ Running manual fetch test for 15 gaps on {exchange_id} {symbol}")

    start_4yr = now - pd.Timedelta(days=4*365)
    gaps_4yr = [(start_4yr + timedelta(days=7*i), start_4yr + timedelta(days=7*(i+1))) for i in range(5)]

    start_2yr = now - pd.Timedelta(days=2*365)
    gaps_2yr = [(start_2yr + timedelta(days=7*i), start_2yr + timedelta(days=7*(i+1))) for i in range(5)]

    gaps_recent = [(now - timedelta(days=7*(i+1)), now - timedelta(days=7*i)) for i in reversed(range(5))]

    all_gaps = gaps_4yr + gaps_2yr + gaps_recent

    for i, (start, end) in enumerate(all_gaps, 1):
        print(f"\n📦 Gap {i}: {start} to {end}")
        fetch_online_gap(exchange_id, symbol, start, end, timeframe)

def verify_ohlcv(exchange_id, symbol, timeframe="1m"):
    engine = get_engine(low_concurrency=True)
    query = f"""
        SELECT timestamp
        FROM ohlcv
        WHERE exchange = '{exchange_id}'
        AND symbol = '{symbol}'
        AND timeframe = '{timeframe}'
        ORDER BY timestamp ASC
    """
    with engine.connect() as conn:
        df = pd.read_sql(text(query), conn)

    if df.empty:
        print(f"[check_pair] No data found for {exchange_id} {symbol}")
        return

    print(f"[check_pair] Checking {exchange_id} {symbol} — {len(df)} rows")
    missing = check_missing_intervals(df)
    duplicates = check_duplicates(df, exchange_id, symbol, timeframe)

    for idx, (start, end) in enumerate(missing):
        print(f"[check_pair] Missing interval: {start} to {end}")
        log_missing_chunk_historical(
            exchange=exchange_id,
            symbol=symbol,
            gap_start=start,
            gap_end=end,
            timeframe=timeframe,
            notes="missing gap",
        )
        if idx < 5:
            fetch_online_gap(exchange_id, symbol, start, end, timeframe)

    if not missing:
        print("[check_pair] ✓ No missing intervals found.")

    if not duplicates.empty:
        print(f"[check_pair] ⚠ Found {len(duplicates)} duplicate rows:")
        print(duplicates)

if __name__ == "__main__":
    parser = argparse.ArgumentParser()
    parser.add_argument("--exchange", required=True, help="Exchange name (e.g., binance)")
    parser.add_argument("--symbol", required=True, help="Symbol pair (e.g., BTC/USDT)")
    parser.add_argument("--timeframe", default="1m", help="Timeframe (default: 1m)")
    parser.add_argument("--test-gaps", action="store_true", help="Run manual test for hardcoded gap intervals")
    args = parser.parse_args()

    if args.test_gaps:
        test_manual_gaps(args.exchange, args.symbol, args.timeframe)
    else:
        verify_ohlcv(args.exchange, args.symbol, args.timeframe)
