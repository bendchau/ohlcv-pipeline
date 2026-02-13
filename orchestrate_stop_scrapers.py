import os
import subprocess
import time
from concurrent.futures import ThreadPoolExecutor, as_completed

# -----------------------------
# Configuration
# -----------------------------
ENV_DIR = "env_files"
SSH_KEY_PATH = "C:/Users/bendc/.ssh/private_key"
SSH_OPTIONS = f'-i "{SSH_KEY_PATH}" -o StrictHostKeyChecking=no -o UserKnownHostsFile=/dev/null'
MAX_RETRIES = 5
RETRY_DELAY = 5  # seconds

# -----------------------------
# Helper to load remote hosts
# -----------------------------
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

# -----------------------------
# Remote stop logic
# -----------------------------
def stop_remote(env_file, host):
    print(f"🛑 Force stopping on {host} ({env_file})...")

    remote_cmd = (
        "echo '[stop] Killing screens...'; "
        "killall -q screen || true; "
        "echo '[stop] Killing python3...'; "
        "pkill -9 -f python3 || true; "
        "echo '[stop] Killing Docker containers...'; "
        "docker kill $(docker ps -q) || true; "
        "echo '[stop] Done.'"
    )

    for attempt in range(1, MAX_RETRIES + 1):
        try:
            print(f"[DEBUG] Attempt {attempt}: Connecting to {host}...")
            ssh_cmd = f'ssh {SSH_OPTIONS} {host} "{remote_cmd}"'

            result = subprocess.run(
                ssh_cmd,
                shell=True,
                capture_output=True,
                text=True,
                timeout=30,
            )

            stdout = result.stdout.strip()
            stderr = result.stderr.strip()

            print(f"✅ Finished on {host} (attempt {attempt})")
            if stdout:
                print(f"[stdout]\n{stdout}")
            if stderr and "Permanently added" not in stderr:
                print(f"[stderr]\n{stderr}")

            return  # Success
        except subprocess.TimeoutExpired:
            print(f"⏳ Timeout on {host} (attempt {attempt})")
        except Exception as e:
            print(f"❌ Unexpected error on {host} (attempt {attempt}): {e}")

        time.sleep(RETRY_DELAY)

    print(f"⚠️ Failed to stop {host} after {MAX_RETRIES} attempts.")

# -----------------------------
# Parallel execution
# -----------------------------
def stop_all_screens_and_containers():
    hosts = get_remote_hosts()
    if not hosts:
        print("⚠️  No remote hosts found.")
        return

    with ThreadPoolExecutor(max_workers=len(hosts)) as executor:
        futures = [executor.submit(stop_remote, env_file, host) for env_file, host in hosts]
        for f in as_completed(futures):
            _ = f.result()

    print("✅ All stop requests completed.")

# -----------------------------
# Entry point
# -----------------------------
if __name__ == "__main__":
    stop_all_screens_and_containers()
