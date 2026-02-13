import os
from utils.db_utils import get_engine, read_df_from_sql
import pandas as pd

def load_config(scraper_id=None):
    """
    Loads exchange and symbol config for this scraper instance,
    including optional API credentials (api_key, api_secret, passphrase).
    Returns a config dictionary with:
    - exchanges[exchange] = { rate_limit, fetch_limit, symbols[], credentials_by_symbol{} }
    - scraper_assignments[scraper_id] = list of (exchange, symbol) tuples
    """
    engine = get_engine()
    query = "SELECT * FROM scraper_config"
    if scraper_id is not None:
        query += f" WHERE scraper_id = {int(scraper_id)}"

    df = read_df_from_sql(query, engine)

    config = {
        "exchanges": {},
        "scraper_assignments": {},
    }

    for _, row in df.iterrows():
        ex = row["exchange"]
        sym = row["symbol"]
        sid = str(row["scraper_id"])

        # Init exchange entry if new
        if ex not in config["exchanges"]:
            config["exchanges"][ex] = {
                "rate_limit_per_sec": row["rate_limit_per_sec"],
                "fetch_limit": row["fetch_limit"],
                "symbols": [],
                "credentials_by_symbol": {},  # ← NEW
            }

        config["exchanges"][ex]["symbols"].append(sym)

        # Store credentials for this symbol if any
        if (
            ("api_key" in row and pd.notnull(row["api_key"])) or
            ("api_secret" in row and pd.notnull(row["api_secret"])) or
            ("passphrase" in row and pd.notnull(row["passphrase"]))
        ):
            config["exchanges"][ex]["credentials_by_symbol"][sym] = {
                "api_key": row.get("api_key"),
                "api_secret": row.get("api_secret"),
                "passphrase": row.get("passphrase"),
            }

        # Scraper assignments
        if sid not in config["scraper_assignments"]:
            config["scraper_assignments"][sid] = []
        config["scraper_assignments"][sid].append((ex, sym))

    return config

