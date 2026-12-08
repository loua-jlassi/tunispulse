#!/usr/bin/env bash
# Démarre un Kafka KRaft local si le port 9092 est libre.
set -euo pipefail
ROOT="$(cd "$(dirname "$0")/.." && pwd)"
TOOLS="$ROOT/.tools"
KAFKA_DIR="$TOOLS/kafka"
mkdir -p "$TOOLS"

if [[ ! -x "$KAFKA_DIR/bin/kafka-server-start.sh" ]]; then
  echo "Téléchargement de Kafka 3.8.1..."
  curl -L --fail --retry 5 --retry-all-errors -C - -o "$TOOLS/kafka.tgz" "https://archive.apache.org/dist/kafka/3.8.1/kafka_2.13-3.8.1.tgz"
  tar -xzf "$TOOLS/kafka.tgz" -C "$TOOLS"
  rm -rf "$KAFKA_DIR"
  mv "$TOOLS/kafka_2.13-3.8.1" "$KAFKA_DIR"
  rm -f "$TOOLS/kafka.tgz"
fi

if nc -z localhost 9092 >/dev/null 2>&1; then
  echo "Kafka déjà en écoute sur le port 9092."
  exit 0
fi

export KAFKA_HEAP_OPTS="${KAFKA_HEAP_OPTS:--Xmx512M -Xms256M}"
LOG_DIR="/tmp/kraft-combined-logs"
if [[ ! -f "$LOG_DIR/meta.properties" ]]; then
  "$KAFKA_DIR/bin/kafka-storage.sh" format -t "4L6g3nShT-eMCtK--X86sw" -c "$KAFKA_DIR/config/kraft/server.properties"
fi

nohup "$KAFKA_DIR/bin/kafka-server-start.sh" "$KAFKA_DIR/config/kraft/server.properties" > "$TOOLS/kafka.log" 2>&1 &
echo $! > "$TOOLS/kafka.pid"
echo "Démarrage de Kafka (pid $(cat "$TOOLS/kafka.pid"))..."

for _ in $(seq 1 45); do
  if nc -z localhost 9092 >/dev/null 2>&1; then
    echo "Kafka prêt."
    exit 0
  fi
  sleep 1
done

echo "Kafka ne répond pas. Dernières lignes de $TOOLS/kafka.log :" >&2
tail -n 40 "$TOOLS/kafka.log" >&2 || true
exit 1
