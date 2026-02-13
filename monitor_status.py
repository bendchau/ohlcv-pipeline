import os
import subprocess

ENV_DIR = "env_files"
SSH_KEY_PATH = "C:/Users/bendc/.ssh/private_key"
SSH_OPTIONS = f'-i "{SSH_KEY_PATH}" -o StrictHostKeyChecking=no -o UserKnownHostsFile=/dev/null'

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

def list_active_screens_and_logs():
    hosts = get_remote_hosts()
    if not hosts:
        print("⚠️  No remote hosts found.")
        return

    for env_file, host in hosts:
        print(f"\n🔍 Checking on {host} ({env_file})...")

        # Check screens
        screen_cmd = (
            f"ssh {SSH_OPTIONS} {host} "
            "\"screen -ls | grep scraper_ || echo 'No active scraper screens'\""
        )
        screen_result = subprocess.run(screen_cmd, shell=True, capture_output=True, text=True)
        if screen_result.stdout:
            print("Screen Sessions:\n", screen_result.stdout.strip())
        if screen_result.stderr:
            print("⚠️ SSH error (screen):", screen_result.stderr.strip())

        # Show running Docker containers
        docker_ps_cmd = (
            f"ssh {SSH_OPTIONS} {host} "
            "\"cd ~/crypto_scraper && "
            "(if command -v docker-compose > /dev/null; then docker-compose ps -a; else docker compose ps -a; fi)\""
        )
        ps_result = subprocess.run(docker_ps_cmd, shell=True, capture_output=True, text=True)
        print("Docker Compose Status:\n", ps_result.stdout.strip())

        # Show last 20 lines of logs for scraper & healer
        for service in ("scraper", "healer"):
            log_cmd = (
                f"ssh {SSH_OPTIONS} {host} "
                f"\"cd ~/crypto_scraper && "
                f"(if command -v docker-compose > /dev/null; then docker-compose logs --tail=20 {service}; "
                f"else docker compose logs --tail=20 {service}; fi)\""
            )
            log_result = subprocess.run(log_cmd, shell=True, capture_output=True, text=True)
            print(f"Last 20 lines of {service} logs:\n", log_result.stdout.strip())
            if log_result.stderr:
                print(f"⚠️ SSH error ({service} logs):", log_result.stderr.strip())

if __name__ == "__main__":
    list_active_screens_and_logs()
