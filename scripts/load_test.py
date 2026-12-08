"""Publie un lot de messages trafic et mesure le débit. Kafka doit déjà tourner."""

from __future__ import annotations

import sys
import time
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT))

from common.kafka_io import build_producer, ensure_topics, wait_for_kafka


def main() -> None:
    count = int(sys.argv[1]) if len(sys.argv) > 1 else 2000
    bootstrap = "localhost:9092"
    wait_for_kafka(bootstrap, timeout=20)
    ensure_topics(bootstrap)
    producer = build_producer(bootstrap)
    started = time.time()
    for index in range(count):
        producer.send(
            "traffic",
            key="Lac 1",
            value={
                "event_id": f"load-{index}",
                "ts": "2026-12-07T08:00:00.000Z",
                "ts_ms": 1765094400000 + index,
                "zone": "Lac 1",
                "lat": 36.83,
                "lon": 10.23,
                "vehicle_count": 120,
                "avg_speed_kmh": 34,
                "sensor_id": "CAP-load",
            },
        )
    producer.flush()
    elapsed = time.time() - started
    print(f"{count} messages en {elapsed:.2f} s ({count / elapsed:.0f} msg/s)")
    producer.close()


if __name__ == "__main__":
    main()
