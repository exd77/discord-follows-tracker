#!/usr/bin/env bash
# Start Discord X Follows Tracker Bot
# Uses the shared venv from /home/ubuntu/discord/venv-tweets

set -euo pipefail

SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
VENV_PYTHON="/home/ubuntu/discord/venv-tweets/bin/python3"

echo "🚀 Starting Discord X Follows Tracker Bot..."
echo "📁 Directory: $SCRIPT_DIR"
echo "🐍 Python:    $VENV_PYTHON"
echo ""

cd "$SCRIPT_DIR"
# Remove stale lock file and use flock to ensure single instance
LOCKFILE="$SCRIPT_DIR/bot.lock"
exec 200>"$LOCKFILE"
if ! flock -n 200; then
    echo "❌ Another instance is already running!"
    exit 1
fi
exec "$VENV_PYTHON" bot.py
