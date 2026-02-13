import argparse
import os
import sys

from scan_gaps_cex import scan_gaps  # now includes coalesce + split
from utils.db_utils import get_engine  # still used elsewhere if needed

def smart_backfill(minutes_back, scraper_id, verbose=False):
    if verbose:
        print(f"[backfill] Scanning historical gaps ({minutes_back} mins back)...")
    try:
        scan_gaps(scraper_id, minutes_back, mode="historical", verbose=verbose)
        if verbose:
            print("[backfill] ✅ Scan complete. Gaps queued for healing.")
    except Exception as e:
        print(f"[backfill] ❌ Failed: {e}")
        sys.exit(1)

if __name__ == "__main__":
    parser = argparse.ArgumentParser(
        description="Backfill historical OHLCV gaps by scanning and logging missing data."
    )
    parser.add_argument(
        "--minutes_back",
        type=float,
        default=20160,
        help="How many minutes of data to scan for gaps (e.g. 2102400 for 4 years)."
    )
    parser.add_argument(
        "--scraper_id",
        type=int,
        default=None,
        help="Scraper instance ID (via arg or env SCRAPER_ID)."
    )
    parser.add_argument(
        "--verbose",
        action="store_true",
        help="Enable verbose TEMPLOG output"
    )
    args = parser.parse_args()

    scraper_id = args.scraper_id
    if scraper_id is None:
        env_id = os.environ.get("SCRAPER_ID")
        if env_id:
            scraper_id = int(env_id)
        else:
            print("❌ You must provide --scraper_id or set SCRAPER_ID in the environment.")
            sys.exit(1)

    smart_backfill(args.minutes_back, scraper_id, verbose=args.verbose)
