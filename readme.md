
# 📡 Crypto Scraper Infrastructure

A modular, distributed system for ingesting and healing OHLCV data from centralized exchanges (CEX) using `ccxt`, PostgreSQL (TimescaleDB), and distributed scrapers across Dockerized VPS instances.

---

## 📁 Project Structure

```
project_root/
├── config/
│   └── db.yaml                        # Database connection config
├── env_files/
│   ├── .env.live1, .env.hist1        # Per-scraper environment (REMOTE_HOST, SCRAPER_ID, MODE)

├── utils/
│   ├── config_utils.py               # Loads config YAML + scraper assignments
│   ├── data_fetch_utils.py           # Locking, chunking, rate limits, gap logging
│   └── db_utils.py                   # SQLAlchemy engine, upsert helpers

├── loop_live_ingest.py               # Main real-time ingestion loop (locked per symbol)
├── loop_heal_gaps.py                 # Persistent gap healing (live + historical modes)
├── backfill_cex.py                   # Deep historical backfill by minutes
├── backfill_cex_live.py              # Recent backfill from scraper_state
├── heal_gaps_cex.py                  # One-shot batch gap healing
├── scan_gaps_cex.py                  # Shared gap finder for ingestion or healing

├── probe_initial_gap_scan.py         # First-time scan to seed historical gap ranges
├── verify_fill_percent.py            # Calculates fill % for gaps
├── check_cex_pair.py                 # Manual validator for missing/duplicate OHLCV
├── audit_false_positives.py          # Finds gaps marked abandoned that were partially filled
├── mark_unrecoverable_gaps.py        # Flags gaps as unrecoverable based on rules

├── orchestrate_scrapers.py           # Main orchestrator: launches Docker scrapers via SSH + screen
├── orchestrate_init_probe_scan.py    # Remote historical gap probing launcher
├── orchestrate_stop_scrapers.py      # Kills all running screen sessions
├── monitor_status.py                 # Screen and log status dashboard

├── docker-compose.yml                # Docker services: scraper + healer
├── Dockerfile                        # Builds runtime environment
└── requirements.txt                  # Locked dependencies (matches dev machine)
```

---

## 🧠 Database Tables & Indexes

| Table                       | Purpose                                        | Key Indexes                                                                                         |
| --------------------------- | ---------------------------------------------- | --------------------------------------------------------------------------------------------------- |
| `ohlcv`                     | Canonical OHLCV price data                     | Unique on (`exchange`, `symbol`, `timeframe`, `timestamp`)                                          |
| `scraper_config`            | Symbol assignments and rate limits per scraper | Primary on (`exchange`, `symbol`), Index on `scraper_id`                                            |
| `scraper_state`             | Tracks last scraped timestamps                 | Primary on (`exchange`, `symbol`)                                                                   |
| `missing_chunks_live`       | Real-time ingestion gaps                       | Unique on (`exchange`, `symbol`, `timeframe`, `gap_start`, `gap_end`), Index on `resolution_status` |
| `missing_chunks_historical` | Historical backfill gaps                       | Same as live gaps table                                                                             |

*Note:* The `skipped_symbols` table was removed; invalid symbols are marked by `scraper_id = -1` in `scraper_config`.

---

## ⚙️ Usage Overview

### 🔁 Live Ingestion

```bash
SCRAPER_ID=1 python loop_live_ingest.py
```

### 🛠 Historical Backfill

```bash
python backfill_cex.py --minutes_back 43200 --scraper_id 1
```

### ⏪ Live Backfill (Recent)

```bash
python backfill_cex_live.py --scraper_id 1
```

### 🩹 Healing Gaps

* Continuous:

  ```bash
  python loop_heal_gaps.py --scraper_id 1 --mode historical
  ```
* One-shot:

  ```bash
  python heal_gaps_cex.py --scraper_id 1 --mode live
  ```

### 🔎 Initial Gap Scan & Probing

```bash
python probe_initial_gap_scan.py --scraper_id 1 --force --verbose
```

### 🧪 One-time Utilities

```bash
python verify_fill_percent.py --scraper_id 1 --mode historical --verbose
python audit_false_positives.py --scraper_id 1 --mode live --verbose
python mark_unrecoverable_gaps.py --scraper_id 1 --mode historical --verbose
python check_cex_pair.py --exchange binance --symbol BTC/USDT
```

---

## 🚀 Remote Scraper Deployment

Dockerized scrapers orchestrated remotely:

```bash
# Launch all scrapers (live + historical)
python orchestrate_scrapers.py --all-modes

# Launch just historical scrapers
python orchestrate_scrapers.py --all --mode historical

# Launch one target
python orchestrate_scrapers.py --target live1 --mode live
```

Each `.env.*` file in `env_files/` must define:

```env
REMOTE_HOST=xxx.xxx.xxx.xxx
SCRAPER_ID=1
MODE=live
```

---

## 🗂️ RUNNING SCRAPER 0 (MY PC)

| Purpose                  | PowerShell Command                                                                                               |
| ------------------------ | ---------------------------------------------------------------------------------------------------------------- |
| Set Env Vars             | $env:SCRAPER_ID = "0"<br>$env:MODE = "historical"                                           |
| Backfill Historical      | python backfill\_cex.py --scraper\_id 0 --verbose                                                                |
| Backfill Live            | python backfill\_cex\_live.py --scraper\_id 0 --verbose                                                          |
| Healing Loop (Hist)      | python loop\_heal\_gaps.py --mode historical --scraper\_id 0 --verbose                                           |
| Live Ingest Loop         | $env:SCRAPER_ID = "0"<br>$env:MODE = "live"<br>python loop_live_ingest.py --scraper_id 0 --verbose
| Initial Gap Scan & Probe | python probe\_initial\_gap\_scan.py --scraper\_id 0 --force --verbose                                            |
| Verify Fill Percentage   | python verify\_fill\_percent.py --scraper\_id 0 --mode historical --verbose                                      |

---

## 💡 System Tips & Gotchas

* Always use `python3` in Docker or locally
* Use `upsert_df()` for all ingestion
* All timestamps must be UTC and normalized with `_ts()`
* Scrapers ignore symbols with `scraper_id = -1`
* Run `dos2unix` on `.sh` files after copying from Windows
* Typical safe `fetch_limit` is 300 for CCXT calls
* Abandoned gaps aren’t always broken — verify with manual scans
* Backfills in live mode are shallow and based on scraper\_state
