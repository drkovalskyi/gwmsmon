#!/bin/bash
# Deploy gwmsmon to vocms860.cern.ch
#
# Usage: ./deploy.sh [--restart] [--canary]
#   --restart   restart collector and web after sync (default: sync only)
#   --canary    additionally run one --check cycle alongside the live
#               collector before restarting services; aborts deploy on
#               failure (off by default — pytest covers most regressions)
#
# What it does:
#   1. Syncs src/gwmsmon/ and systemd/ to the server with correct permissions
#   2. Clears __pycache__ so new code is picked up
#   3. (--canary only) runs gwmsmon-collect --check against the live pool
#   4. With --restart: stops services, installs unit files, starts services,
#      verifies health (collector, web, MCP server, why-idle timer)

set -euo pipefail

HOST="gwmsmon@vocms860.cern.ch"
REMOTE_BASE="/opt/gwmsmon"
REMOTE_SRC="$REMOTE_BASE/src/gwmsmon"
LOCAL_SRC="$(dirname "$0")/src/gwmsmon"
LOCAL_SYSTEMD="$(dirname "$0")/systemd"
RESTART=false
CANARY=false

for arg in "$@"; do
  case "$arg" in
    --restart) RESTART=true ;;
    --canary) CANARY=true ;;
    *) echo "Unknown arg: $arg"; exit 1 ;;
  esac
done

# --- 1. Sync source ---
echo "==> Syncing source to $HOST:$REMOTE_SRC"
rsync -rlpt --delete --chmod=Do+rx,Fo+r \
  --exclude='__pycache__' \
  "$LOCAL_SRC/" "$HOST:$REMOTE_SRC/"

echo "==> Syncing systemd service files"
rsync -rlpt --chmod=Fo+r \
  "$LOCAL_SYSTEMD/" "$HOST:$REMOTE_BASE/systemd/"

# --- 2. Clear bytecode cache ---
echo "==> Clearing __pycache__"
ssh "$HOST" "find $REMOTE_SRC -type d -name __pycache__ -exec rm -rf {} + 2>/dev/null || true"

echo "==> Sync complete"

if [ "$RESTART" = false ]; then
  echo "Use --restart to restart collector, web and MCP server"
  exit 0
fi

# --- 3. Optional canary cycle (--canary) ---
# Off by default — `pytest` already covers regressions in <2s. Use
# --canary when changing the data pipeline (query/state/convert) and
# you want a real-pool smoke run before flipping services. Runs the
# new code's --check mode alongside the live collector (no lock, no
# flush) and aborts the deploy on failure without touching services.
if [ "$CANARY" = true ]; then
  echo "==> Canary cycle (--check, runs alongside live collector)"
  canary_log=$(mktemp)
  if ! ssh "$HOST" \
      "PYTHONPATH=/opt/gwmsmon/src /usr/bin/python3 -m gwmsmon.collector --config /etc/gwmsmon.conf --check" \
      >"$canary_log" 2>&1; then
    echo "==> Canary FAILED — services were NOT touched, fix and re-run"
    echo "--- last 40 lines of canary output ---"
    tail -40 "$canary_log"
    rm -f "$canary_log"
    exit 1
  fi
  tail -3 "$canary_log"
  rm -f "$canary_log"
  echo "  Canary OK"
fi

# --- 4. Stop services and kill orphans ---
echo "==> Stopping services"
ssh "$HOST" bash <<'STOP'
sudo systemctl stop gwmsmon-collect gwmsmon-web gwmsmon-mcp 2>/dev/null || true

# Kill ANY orphan gwmsmon processes (from old setsid deploys)
orphans=$(pgrep -u gwmsmon -f 'gwmsmon\.(collector|web|mcp)' || true)
if [ -n "$orphans" ]; then
  echo "  Killing orphan PIDs: $orphans"
  kill -9 $orphans 2>/dev/null || true
  sleep 1
fi

# Release ports 5000 (web) and 5001 (MCP) if still held
sudo fuser -k 5000/tcp 5001/tcp 2>/dev/null || true
sleep 1

# Verify clean
remaining=$(pgrep -u gwmsmon -f 'gwmsmon\.(collector|web|mcp)' || true)
if [ -n "$remaining" ]; then
  echo "  ERROR: processes still running: $remaining"
  exit 1
fi
echo "  All processes stopped"
STOP

# --- 5. Install service files if changed ---
echo "==> Installing service files"
ssh "$HOST" bash <<INSTALL
RELOAD=false
for unit in gwmsmon-collect.service gwmsmon-web.service gwmsmon-mcp.service \
            gwmsmon-why-idle.service gwmsmon-why-idle.timer; do
  if ! diff -q "$REMOTE_BASE/systemd/\$unit" "/etc/systemd/system/\$unit" >/dev/null 2>&1; then
    echo "  Updating \$unit"
    sudo cp "$REMOTE_BASE/systemd/\$unit" "/etc/systemd/system/\$unit"
    RELOAD=true
  fi
done
if [ "\$RELOAD" = true ]; then
  echo "  Reloading systemd daemon"
  sudo systemctl daemon-reload
fi
for unit in gwmsmon-collect gwmsmon-web gwmsmon-mcp gwmsmon-why-idle.timer; do
  sudo systemctl is-enabled --quiet \$unit || sudo systemctl enable --quiet \$unit
done
INSTALL

# --- 6. Start services ---
echo "==> Starting services"
ssh "$HOST" bash <<'START'
sudo systemctl start gwmsmon-collect
sudo systemctl start gwmsmon-web
sudo systemctl start gwmsmon-mcp
sudo systemctl start gwmsmon-why-idle.timer
START

# --- 7. Verify ---
echo "==> Verifying services"
ssh "$HOST" bash <<'VERIFY'
ok=true
if sudo systemctl is-active --quiet gwmsmon-collect; then
  echo "  collector: active"
else
  echo "  ERROR: collector not running"
  sudo journalctl -u gwmsmon-collect -n 20 --no-pager
  ok=false
fi
if sudo systemctl is-active --quiet gwmsmon-web; then
  echo "  web: active"
else
  echo "  ERROR: web not running"
  sudo journalctl -u gwmsmon-web -n 20 --no-pager
  ok=false
fi
if sudo systemctl is-active --quiet gwmsmon-mcp; then
  echo "  mcp: active"
else
  echo "  ERROR: mcp not running"
  sudo journalctl -u gwmsmon-mcp -n 20 --no-pager
  ok=false
fi
if sudo systemctl is-active --quiet gwmsmon-why-idle.timer; then
  echo "  why-idle timer: active"
else
  echo "  ERROR: why-idle timer not active"
  ok=false
fi
[ "$ok" = true ] || exit 1
VERIFY

# --- 8. Health check web ---
echo "==> Health check"
sleep 2
fail=0
for path in /prodview/ /analysisview/ /globalview/ /poolview/ /factoryview/ /status; do
  http_code=$(ssh "$HOST" "curl -s -o /dev/null -w '%{http_code}' http://127.0.0.1:5000$path")
  if [ "$http_code" = "200" ]; then
    echo "  $path OK"
  else
    echo "  WARNING: $path returned HTTP $http_code"
    fail=1
  fi
done
mcp_init='{"jsonrpc":"2.0","id":1,"method":"initialize","params":{"protocolVersion":"2025-06-18","capabilities":{},"clientInfo":{"name":"deploy","version":"1"}}}'
mcp_reply=$(ssh "$HOST" "curl -s -H 'Content-Type: application/json' -d '$mcp_init' http://127.0.0.1:5001/mcp" || true)
if [[ "$mcp_reply" == *'"protocolVersion"'* ]]; then
  echo "  /mcp OK"
else
  echo "  WARNING: /mcp did not answer initialize"
  fail=1
fi
if [ "$fail" = 1 ]; then
  echo "==> Deploy completed with health-check warnings"
  exit 1
fi

echo "==> Deploy complete"
