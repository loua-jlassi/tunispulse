#!/usr/bin/env bash
# Lance Kafka, le simulateur, Spark et le dashboard sans Docker.
set -euo pipefail
ROOT="$(cd "$(dirname "$0")/.." && pwd)"
cd "$ROOT"
mkdir -p "$ROOT/.tools" "$ROOT/.pids" "$ROOT/data/live"

if /usr/libexec/java_home -v 21 >/dev/null 2>&1; then
  export JAVA_HOME="$(/usr/libexec/java_home -v 21)"
  export PATH="$JAVA_HOME/bin:$PATH"
fi

if [[ ! -x "$ROOT/.venv/bin/python" ]]; then
  python3.12 -m venv .venv
  .venv/bin/pip install -r requirements.txt
fi
PY="$ROOT/.venv/bin/python"

if [[ ! -f "$ROOT/models/congestion.json" ]]; then
  echo "Entraînement des modèles..."
  "$PY" ml/train.py
fi

bash "$ROOT/scripts/start_kafka.sh"

if [[ -f .pids/simulator.pid ]]; then
  kill "$(cat .pids/simulator.pid)" >/dev/null 2>&1 || true
fi
if [[ -f .pids/spark.pid ]]; then
  kill "$(cat .pids/spark.pid)" >/dev/null 2>&1 || true
fi

"$PY" -u simulator/main.py > "$ROOT/.tools/simulator.log" 2>&1 &
echo $! > .pids/simulator.pid
"$PY" -u spark_jobs/streaming_job.py > "$ROOT/.tools/spark.log" 2>&1 &
echo $! > .pids/spark.pid

cleanup() {
  if [[ -f .pids/simulator.pid ]]; then kill "$(cat .pids/simulator.pid)" >/dev/null 2>&1 || true; fi
  if [[ -f .pids/spark.pid ]]; then kill "$(cat .pids/spark.pid)" >/dev/null 2>&1 || true; fi
}
trap cleanup EXIT INT TERM

echo ""
echo "TunisPulse : http://localhost:8501"
echo "Logs simulateur : .tools/simulator.log"
echo "Logs Spark      : .tools/spark.log"
echo "Arrêt : Ctrl+C, puis bash scripts/stop_local.sh si Kafka doit aussi s'arrêter."
echo ""
"$PY" -m streamlit run dashboard/app.py --server.headless true --server.port 8501 --server.address 0.0.0.0
