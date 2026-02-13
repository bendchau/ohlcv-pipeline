import argparse
import os
import subprocess
import sys

ENV_DIR = "env_files"
SSH_KEY_PATH = "C:/Users/bendc/.ssh/private_key"
SSH_OPTIONS = f'-i "{SSH_KEY_PATH}" -o StrictHostKeyChecking=no -o UserKnownHostsFile=/dev/null'

def get_scraper_id_from_env(env_path):
    try:
        with open(env_path) as f:
            for line in f:
                if line.startswith("SCRAPER_ID="):
                    return line.strip().split("=", 1)[1]
        print(f"[orchestrate_probe] SCRAPER_ID not set in {env_path}")
        return None
    except Exception as e:
        print(f"[orchestrate_probe] Failed to read {env_path}: {e}")
        return None

def get_remote_hosts():
    hosts = []
    for env_file in os.listdir(ENV_DIR):
        if not env_file.startswith(".env."):
            continue
        if "live" not in env_file:  # only live for probe
            continue
        env_path = os.path.join(ENV_DIR, env_file)
        with open(env_path) as f:
            for line in f:
                if line.startswith("REMOTE_HOST="):
                    hosts.append((env_file, line.strip().split("=", 1)[1]))
                    break
    return hosts

def run_remote_probe(env_file: str, host: str, target: str, verbose=False, save_logs=False):
    screen_name = f"probe_{target}"
    base_dir = "~/crypto_scraper"
    env_path = env_file if env_file.startswith(ENV_DIR) else os.path.join(ENV_DIR, env_file)
    scraper_id = get_scraper_id_from_env(env_path)
    if not scraper_id:
        print(f"[orchestrate_probe] SCRAPER_ID not found for {target} ({env_file}) — skipping.")
        return

    verbose_flag = " --verbose" if verbose else ""
    log_redirect = ""
    if save_logs:
        log_redirect = f" >> {base_dir}/{screen_name}_$(date +%Y%m%d_%H%M%S).log 2>&1"

    probe_cmd = (
        f"cd {base_dir} && "
        f"SCRAPER_ID={scraper_id} docker compose run --rm scraper "
        f"python3 probe_initial_gap_scan.py --scraper_id {scraper_id}{verbose_flag} --force"
        f"{log_redirect}"
    )
    subprocess.run(
        f'ssh {SSH_OPTIONS} {host} "screen -dmS {screen_name} bash -c \'{probe_cmd}\'"',
        shell=True
    )

def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--all", action="store_true")
    parser.add_argument("--target")
    parser.add_argument("--verbose", action="store_true")
    parser.add_argument("--save-logs", action="store_true")
    args = parser.parse_args()

    if args.all:
        for env_file, host in get_remote_hosts():
            target = env_file.replace(".env.", "")
            print(f"[orchestrate_probe] Launching probe for {target} on {host}")
            run_remote_probe(
                os.path.join(ENV_DIR, env_file), host, target,
                verbose=args.verbose, save_logs=args.save_logs
            )
    elif args.target:
        env_file = f".env.{args.target}"
        env_path = os.path.join(ENV_DIR, env_file)
        if not os.path.exists(env_path):
            print(f"[orchestrate_probe] No env file for target {args.target}")
            sys.exit(1)
        with open(env_path) as f:
            host = next((line.strip().split("=", 1)[1] for line in f if line.startswith("REMOTE_HOST=")), None)
        if not host:
            print(f"[orchestrate_probe] REMOTE_HOST not set in {env_file}")
            sys.exit(1)
        print(f"[orchestrate_probe] Launching probe for {args.target} on {host}")
        run_remote_probe(
            env_path, host, args.target,
            verbose=args.verbose, save_logs=args.save_logs
        )
    else:
        print("[orchestrate_probe] Please specify --all or --target")

if __name__ == "__main__":
    main()
