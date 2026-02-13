import argparse
import os
import subprocess
import sys
import sqlalchemy
from utils.db_utils import get_engine

ENV_DIR = "env_files"
SSH_KEY_PATH = "C:/Users/bendc/.ssh/private_key"
SSH_OPTIONS = f'-i "{SSH_KEY_PATH}" -o StrictHostKeyChecking=no -o UserKnownHostsFile=/dev/null'

def get_scraper_id_from_env(env_path):
    try:
        with open(env_path) as f:
            for line in f:
                if line.startswith("SCRAPER_ID="):
                    return line.strip().split("=", 1)[1]
        print(f"[orchestrate] SCRAPER_ID not set in {env_path}")
        return None
    except Exception as e:
        print(f"[orchestrate] Failed to read {env_path}: {e}")
        return None

def clean_gaps():
    try:
        engine = get_engine()
        with engine.begin() as conn:
            conn.execute(sqlalchemy.text("""
                DELETE FROM missing_chunks_live
                WHERE gap_end < NOW() - INTERVAL '90 minutes'
            """))
            print("[orchestrate] ✅ Cleaned stale live gaps")
            for table in ["missing_chunks_live", "missing_chunks_historical"]:
                conn.execute(sqlalchemy.text(f"""
                    DELETE FROM {table}
                    WHERE resolution_status = 'resolved'
                """))
                print(f"[orchestrate] ✅ Cleaned resolved gaps from {table}")
    except Exception as e:
        print(f"[orchestrate] ❌ Failed cleaning gaps: {e}")

def get_remote_hosts():
    hosts = []
    for env_file in os.listdir(ENV_DIR):
        if not env_file.startswith(".env."):
            continue
        env_path = os.path.join(ENV_DIR, env_file)
        with open(env_path) as f:
            for line in f:
                if line.startswith("REMOTE_HOST="):
                    remote_host = line.strip().split("=", 1)[1]
                    hosts.append((env_file, remote_host))
                    break
    return hosts

def run_remote_detached(env_file: str, host: str, target: str, mode: str, verbose: bool = False, heal_only: bool = False, save_logs: bool = False):
    screen_name = f"scraper_{target}"
    base_dir = "~/crypto_scraper"
    env_path = env_file if env_file.startswith(ENV_DIR) else os.path.join(ENV_DIR, env_file)
    scraper_id = get_scraper_id_from_env(env_path)
    if not scraper_id:
        print(f"[orchestrate] SCRAPER_ID not found for {target} ({env_file}) — skipping.")
        return

    verbose_flag = " --verbose" if verbose else ""
    log_redirect = f" >> {base_dir}/{screen_name}_$(date +%Y%m%d_%H%M%S).log 2>&1" if save_logs else ""

    if mode == "historical":
        minutes_back = os.environ.get("HISTORICAL_LOOKBACK", "20160")  # default: 20160 -- 14 days 2102400 -- 4 years
        backfill_cmd = (
            f"cd {base_dir} && "
            f"SCRAPER_ID={scraper_id} docker compose run --rm scraper "
            f"python3 backfill_cex.py --minutes_back {minutes_back} --scraper_id {scraper_id}{verbose_flag}"
            f"{log_redirect}"
        )
        subprocess.run(
            f'ssh {SSH_OPTIONS} {host} "screen -dmS {screen_name}_backfill bash -c \'{backfill_cmd}\'"',
            shell=True
        )

        heal_cmd = (
            f"cd {base_dir} && "
            f"SCRAPER_ID={scraper_id} docker compose run --rm healer "
            f"python3 loop_heal_gaps.py --mode historical --scraper_id {scraper_id}{verbose_flag}"
            f"{log_redirect}"
        )
        subprocess.run(
            f'ssh {SSH_OPTIONS} {host} "screen -dmS {screen_name}_heal_hist bash -c \'{heal_cmd}\'"',
            shell=True
        )
    elif mode == "live":
        # NEW: Pre-ingest backfill based on last_scraped_at
        backfill_cmd = (
            f"cd {base_dir} && "
            f"SCRAPER_ID={scraper_id} docker compose run --rm scraper "
            f"python3 backfill_cex_live.py --scraper_id {scraper_id}{verbose_flag}"
            f"{log_redirect}"
        )
        subprocess.run(
            f'ssh {SSH_OPTIONS} {host} "screen -dmS {screen_name}_livebackfill bash -c \'{backfill_cmd}\'"',
            shell=True
        )

        if not heal_only:
            ingest_cmd = (
                f"cd {base_dir} && "
                f"SCRAPER_ID={scraper_id} docker compose run --rm scraper "
                f"python3 loop_live_ingest.py --lookback_minutes 3 --scraper_id {scraper_id}{verbose_flag}"
                f"{log_redirect}"
            )
            subprocess.run(
                f'ssh {SSH_OPTIONS} {host} "screen -dmS {screen_name}_ingest bash -c \'{ingest_cmd}\'"',
                shell=True
            )

        heal_cmd = (
            f"cd {base_dir} && "
            f"SCRAPER_ID={scraper_id} docker compose run --rm healer "
            f"python3 loop_heal_gaps.py --mode live --scraper_id {scraper_id}{verbose_flag}"
            f"{log_redirect}"
        )
        subprocess.run(
            f'ssh {SSH_OPTIONS} {host} "screen -dmS {screen_name}_heal_live bash -c \'{heal_cmd}\'"',
            shell=True
        )


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--all", action="store_true")
    parser.add_argument("--all-modes", action="store_true")
    parser.add_argument("--mode", choices=["live", "historical"])
    parser.add_argument("--target")
    parser.add_argument("--verbose", action="store_true")
    parser.add_argument("--heal-only", action="store_true")
    parser.add_argument("--noclean", action="store_true", help="Skip cleanup of stale/resolved gaps")
    parser.add_argument("--save-logs", action="store_true", help="Save remote logs instead of letting Docker remove them")
    args = parser.parse_args()

    if not args.noclean:
        clean_gaps()

    if args.all_modes:
        for mode in ["historical", "live"]:
            for env_file, host in get_remote_hosts():
                if mode not in env_file:
                    continue
                target = env_file.replace(".env.", "")
                print(f"[orchestrate] Launching {target} on {host}")
                run_remote_detached(
                    os.path.join(ENV_DIR, env_file), host, target, mode,
                    verbose=args.verbose, heal_only=args.heal_only, save_logs=args.save_logs
                )
        return

    if args.all:
        if not args.mode:
            print("[orchestrate] You must specify --mode live or --mode historical with --all")
            sys.exit(1)

        for env_file, host in get_remote_hosts():
            if args.mode not in env_file:
                continue
            target = env_file.replace(".env.", "")
            print(f"[orchestrate] Launching {target} on {host}")
            run_remote_detached(
                os.path.join(ENV_DIR, env_file), host, target, args.mode,
                verbose=args.verbose, heal_only=args.heal_only, save_logs=args.save_logs
            )

    elif args.target:
        if not args.mode:
            print("[orchestrate] You must specify --mode with --target")
            sys.exit(1)

        env_file = f".env.{args.target}"
        env_path = os.path.join(ENV_DIR, env_file)
        if not os.path.exists(env_path):
            print(f"[orchestrate] No env file for target {args.target}")
            sys.exit(1)

        with open(env_path) as f:
            host = next((line.strip().split("=", 1)[1] for line in f if line.startswith("REMOTE_HOST=")), None)

        if not host:
            print(f"[orchestrate] REMOTE_HOST not set in {env_file}")
            sys.exit(1)

        print(f"[orchestrate] Launching {args.target} on {host}")
        run_remote_detached(
            env_path, host, args.target, args.mode,
            verbose=args.verbose, heal_only=args.heal_only, save_logs=args.save_logs
        )
    else:
        print("[orchestrate] Please specify --all, --all-modes, or --target")

if __name__ == "__main__":
    main()
