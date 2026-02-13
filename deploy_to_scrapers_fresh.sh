#!/bin/bash
# === SAFE FULL REDEPLOY WITH DOCKER CHECK ===

PROJECT_DIR=./crypto_scraper
ARCHIVE_NAME=crypto-scraper.tar.gz
ENV_DIR="$PROJECT_DIR/env_files"
SSH_KEY_PATH="/c/Users/bendc/.ssh/private_key"

set -e  # Exit on error

# === Create Archive ===
echo "📦 Creating tarball of the project (excluding .venv, .idea, __pycache__)..."
tar -czf $ARCHIVE_NAME -C $(dirname $PROJECT_DIR) \
  --exclude='.venv' \
  --exclude='.idea' \
  --exclude='__pycache__' \
  $(basename $PROJECT_DIR)

# === Deploy to Each Scraper ===
for env_file_path in "$ENV_DIR"/.env.*; do
  env_filename=$(basename "$env_file_path")
  scraper_name=${env_filename#.env.}  # e.g., hist1, live2

  echo "🔍 Reading REMOTE_HOST from $env_filename..."
  remote_host=$(grep "^REMOTE_HOST=" "$env_file_path" | cut -d'=' -f2)

  if [[ -z "$remote_host" ]]; then
    echo "⚠️  Skipping $scraper_name — no REMOTE_HOST found"
    continue
  fi

  echo "🚀 Redeploying $scraper_name to $remote_host..."

  # === Transfer Archive and Env File ===
  scp -i "$SSH_KEY_PATH" -o StrictHostKeyChecking=no -o UserKnownHostsFile=/dev/null \
      $ARCHIVE_NAME "$remote_host:~/$ARCHIVE_NAME" || { echo "❌ SCP tarball failed for $scraper_name"; continue; }

  ssh -i "$SSH_KEY_PATH" -o StrictHostKeyChecking=no -o UserKnownHostsFile=/dev/null \
      "$remote_host" "mkdir -p ~/crypto_scraper/env_files"

  scp -i "$SSH_KEY_PATH" -o StrictHostKeyChecking=no -o UserKnownHostsFile=/dev/null \
      "$env_file_path" "$remote_host:~/crypto_scraper/env_files/$env_filename" || { echo "❌ SCP env failed for $scraper_name"; continue; }

  # === Remote Setup Block ===
  ssh -i "$SSH_KEY_PATH" -o StrictHostKeyChecking=no -o UserKnownHostsFile=/dev/null \
      "$remote_host" <<EOF
set -e

# Install Docker if not present
if ! command -v docker &> /dev/null; then
  echo "🐳 Installing Docker..."
  curl -fsSL https://get.docker.com -o get-docker.sh
  sh get-docker.sh
fi

# Install Docker Compose plugin if missing
if ! docker compose version &> /dev/null; then
  echo "📦 Installing Docker Compose plugin manually..."
  DOCKER_CONFIG=\${DOCKER_CONFIG:-\$HOME/.docker}
  mkdir -p \$DOCKER_CONFIG/cli-plugins
  curl -SL https://github.com/docker/compose/releases/download/v2.24.5/docker-compose-linux-x86_64 \
    -o \$DOCKER_CONFIG/cli-plugins/docker-compose
  chmod +x \$DOCKER_CONFIG/cli-plugins/docker-compose
fi

# Stop containers, prune Docker state, and remove old project
cd ~
if [ -d crypto_scraper ]; then
  echo "🛑 Stopping and cleaning old Docker containers/images..."
  cd crypto_scraper && docker compose down || true
  cd ~
  docker system prune -af || true
  rm -rf crypto_scraper
fi

# Extract fresh project
echo "📂 Extracting updated project..."
tar -xzf $ARCHIVE_NAME
rm $ARCHIVE_NAME

cd crypto_scraper
cp env_files/$env_filename .env

echo "🔧 Building scraper container (fresh rebuild)..."
docker compose build scraper

echo "✅ Setup complete on $scraper_name ($remote_host)"
EOF

done

# === Local Cleanup ===
echo "🧹 Cleaning up local archive..."
rm $ARCHIVE_NAME

echo "✅ All scraper deployments are complete!"
