"""Connexion Kafka partagée par le simulateur, Spark (alertes) et le dashboard."""

from __future__ import annotations

import json
import time

from kafka import KafkaConsumer, KafkaProducer
from kafka.admin import KafkaAdminClient, NewTopic
from kafka.errors import KafkaError

TOPICS = ("traffic", "air_quality", "weather", "alerts", "control")


def wait_for_kafka(bootstrap: str, timeout: int = 120) -> None:
    deadline = time.time() + timeout
    last_error: Exception | None = None
    while time.time() < deadline:
        admin = None
        try:
            admin = KafkaAdminClient(bootstrap_servers=bootstrap, client_id="tunispulse-wait", request_timeout_ms=5000)
            admin.list_topics()
            return
        except Exception as exc:  # broker pas encore prêt
            last_error = exc
            time.sleep(2)
        finally:
            if admin is not None:
                try:
                    admin.close()
                except KafkaError:
                    pass
    raise TimeoutError(f"Kafka injoignable sur {bootstrap}: {last_error}")


def ensure_topics(bootstrap: str, partitions: int = 3) -> None:
    admin = KafkaAdminClient(bootstrap_servers=bootstrap, client_id="tunispulse-admin", request_timeout_ms=8000)
    try:
        existing = set(admin.list_topics())
        missing = [NewTopic(name=name, num_partitions=partitions, replication_factor=1) for name in TOPICS if name not in existing]
        if missing:
            admin.create_topics(missing, validate_only=False)
    finally:
        admin.close()


def build_producer(bootstrap: str) -> KafkaProducer:
    return KafkaProducer(
        bootstrap_servers=bootstrap,
        key_serializer=lambda key: key.encode("utf-8") if isinstance(key, str) else key,
        value_serializer=lambda value: json.dumps(value, ensure_ascii=False).encode("utf-8"),
        linger_ms=40,
        acks=1,
        retries=3,
        request_timeout_ms=8000,
    )


def build_consumer(bootstrap: str, topic: str, group: str) -> KafkaConsumer:
    return KafkaConsumer(
        topic,
        bootstrap_servers=bootstrap,
        group_id=group,
        auto_offset_reset="latest",
        enable_auto_commit=True,
        value_deserializer=lambda raw: json.loads(raw.decode("utf-8")),
        consumer_timeout_ms=1000,
    )
