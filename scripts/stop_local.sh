#!/usr/bin/env bash
set -euo pipefail
ROOT="$(cd "$(dirname "$0")/.." && pwd)"
for name in simulator spark; do
  pidfile="$ROOT/.pids/$name.pid"
  if [[ -f "$pidfile" ]]; then
    kill "$(cat "$pidfile")" >/dev/null 2>&1 || true
    rm -f "$pidfile"
  fi
done
if [[ -f "$ROOT/.tools/kafka.pid" ]]; then
  kill "$(cat "$ROOT/.tools/kafka.pid")" >/dev/null 2>&1 || true
  rm -f "$ROOT/.tools/kafka.pid"
fi
pkill -f "streamlit run dashboard/app.py" >/dev/null 2>&1 || true
echo "Processus TunisPulse arrêtés."
