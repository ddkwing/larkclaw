#!/bin/bash
cd "$(dirname "$0")"

set -a
[ -f .env ] && source .env
set +a

PORT=${WEBHOOK_PORT:-3000}

# 1. Try to kill by script name
pkill -f "node scripts/bridge-webhook.mjs" 2>/dev/null

# 2. Try to kill by port (if lsof is available)
if command -v lsof >/dev/null 2>&1; then
  PID=$(lsof -t -i:$PORT 2>/dev/null)
  if [ -n "$PID" ]; then
    echo "Killing process $PID on port $PORT..."
    kill -9 $PID 2>/dev/null
  fi
fi

# Wait for port release
sleep 1

echo "Starting bridge on port $PORT..."
exec node scripts/bridge-webhook.mjs
