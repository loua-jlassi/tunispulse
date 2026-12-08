"""Publie trafic, air et météo dans Kafka et écoute le topic control."""

from __future__ import annotations

import logging
import os
import sys
import threading
import time
from datetime import datetime, timedelta, timezone
from pathlib import Path

import numpy as np

ROOT = Path(__file__).resolve().parents[1]
if str(ROOT) not in sys.path:
    sys.path.insert(0, str(ROOT))

from common.generator import CITYWIDE, SCENARIO_TYPES, TunisGenerator, generate_history
from common.io_utils import append_jsonl, atomic_write_json, rotate_jsonl
from common.kafka_io import build_consumer, build_producer, ensure_topics, wait_for_kafka
from common.timeutil import iso, utcnow
from common.zones import load_zones

logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(message)s")
LOG = logging.getLogger("simulator")

DATA = Path(os.environ.get("DATA_DIR", ROOT / "data"))
LIVE = DATA / "live"
BOOTSTRAP = os.environ.get("KAFKA_BOOTSTRAP", "localhost:9092")
SEED = int(os.environ.get("SEED", "42"))
NULLABLE = {
    "traffic": ["avg_speed_kmh", "vehicle_count"],
    "air_quality": ["pm25", "pm10", "no2"],
    "weather": ["temp_c", "rain_mm", "wind_kmh"],
}


def _num(value, ndigits: int = 2):
    if value is None:
        return None
    try:
        number = float(value)
    except (TypeError, ValueError):
        return None
    if number != number:
        return None
    return round(number, ndigits)


def _native(measured: dict) -> dict:
    value = measured.get("congestion")
    return {
        "ts": iso(measured["ts"]),
        "zone": measured["zone"],
        "zone_id": measured["zone_id"],
        "lat": measured["lat"],
        "lon": measured["lon"],
        "vehicle_count": None if measured["vehicle_count"] is None else round(float(measured["vehicle_count"]), 2),
        "avg_speed_kmh": None if measured["avg_speed_kmh"] is None else round(float(measured["avg_speed_kmh"]), 2),
        "pm25": round(float(measured["pm25"]), 2),
        "pm10": round(float(measured["pm10"]), 2),
        "no2": round(float(measured["no2"]), 2),
        "temp_c": round(float(measured["temp_c"]), 2),
        "rain_mm": round(float(measured["rain_mm"]), 2),
        "wind_kmh": round(float(measured["wind_kmh"]), 2),
        "congestion": None if value is None else round(float(value), 4),
        "capacity": measured["capacity"],
        "free_flow_kmh": measured["free_flow_kmh"],
        "scenarios": measured.get("scenarios") or [],
    }


def warmup(generator_seed: int) -> None:
    LIVE.mkdir(parents=True, exist_ok=True)
    now = utcnow().replace(second=0, microsecond=0)
    start = now - timedelta(hours=3)
    frame, _journal = generate_history(
        start=start,
        end=now,
        seed=generator_seed + 3,
        incidents=False,
        step_minutes=1,
    )
    actuals = LIVE / "actuals.jsonl"
    if actuals.exists():
        actuals.unlink()
    for row in frame.itertuples(index=False):
        append_jsonl(
            actuals,
            {
                "ts": iso(row.ts.to_pydatetime()),
                "zone": row.zone,
                "zone_id": row.zone_id,
                "lat": row.lat,
                "lon": row.lon,
                "vehicle_count": _num(row.vehicle_count),
                "avg_speed_kmh": _num(row.avg_speed_kmh),
                "pm25": _num(row.pm25),
                "pm10": _num(row.pm10),
                "no2": _num(row.no2),
                "temp_c": _num(row.temp_c),
                "rain_mm": _num(row.rain_mm),
                "wind_kmh": _num(row.wind_kmh),
                "congestion": _num(row.congestion, 4),
                "capacity": row.capacity,
                "free_flow_kmh": row.free_flow_kmh,
                "scenarios": [],
            },
        )
    atomic_write_json(LIVE / "simulator.ready", {"ready_at": iso(utcnow()), "warmup_from": iso(start)})
    LOG.info("Préchauffage écrit : %s points", len(frame))


def listen_control(generator: TunisGenerator, state: dict, stop: threading.Event) -> None:
    consumer = build_consumer(BOOTSTRAP, "control", "tunispulse-simulator")
    while not stop.is_set():
        polled = consumer.poll(timeout_ms=800)
        for records in polled.values():
            for record in records:
                apply_control(generator, state, record.value)
    consumer.close()


def apply_control(generator: TunisGenerator, state: dict, message: dict) -> None:
    action = message.get("action", "start")
    now = utcnow()
    if action == "set_rate":
        tick = float(message.get("tick_seconds", state["tick"]))
        state["tick"] = min(10.0, max(0.4, tick))
        LOG.info("Débit réglé : un relevé toutes les %.1f s", state["tick"])
        return
    if action in ("stop", "stop_all"):
        generator.stop_all(now)
        LOG.info("Scénarios arrêtés")
        return
    kind = message.get("scenario")
    if kind not in SCENARIO_TYPES:
        LOG.warning("Scénario ignoré : %s", kind)
        return
    zone = message.get("zone") or "*"
    if kind in CITYWIDE:
        zone = "*"
    duration = int(message.get("duration_sec", 180))
    scenario = generator.start_scenario(kind, zone, now, duration_sec=duration, mode=message.get("mode"))
    append_jsonl(
        DATA / "incidents.jsonl",
        {
            "type": kind,
            "zone": zone,
            "start": iso(scenario["start"]),
            "end": iso(scenario["end"]),
            "source": "live",
        },
    )
    LOG.info("Scénario %s sur %s pendant %ss", kind, zone, duration)


def imperfect(payload: dict, rng: np.random.Generator, now: datetime) -> dict:
    body = dict(payload["value"])
    if rng.random() < 0.01:
        late = now - timedelta(seconds=int(rng.integers(30, 120)))
        body["ts"] = iso(late)
        body["ts_ms"] = int(late.timestamp() * 1000)
    fields = NULLABLE.get(payload["topic"], [])
    if fields and rng.random() < 0.01:
        body[str(rng.choice(fields))] = None
    return body


def main() -> None:
    LIVE.mkdir(parents=True, exist_ok=True)
    LOG.info("Attente de Kafka sur %s", BOOTSTRAP)
    wait_for_kafka(BOOTSTRAP)
    ensure_topics(BOOTSTRAP)
    warmup(SEED)
    zones = load_zones()
    generator = TunisGenerator(zones=zones, seed=SEED)
    producer = build_producer(BOOTSTRAP)
    rng = np.random.default_rng(SEED + 99)
    state = {"tick": float(os.environ.get("TICK_SECONDS", "2")), "published": 0}
    stop = threading.Event()
    thread = threading.Thread(target=listen_control, args=(generator, state, stop), daemon=True)
    thread.start()
    LOG.info("Simulateur en marche (seed=%s)", SEED)
    try:
        while True:
            started = time.time()
            now = utcnow()
            generator.expire(now)
            payloads = generator.messages(now)
            zones_state = []
            seen = set()
            for payload in payloads:
                body = imperfect(payload, rng, now)
                producer.send(payload["topic"], key=payload["key"], value=body)
                state["published"] += 1
                if rng.random() < 0.02:
                    producer.send(payload["topic"], key=payload["key"], value=body)
                    state["published"] += 1
                measured = payload["measured"]
                if measured["zone"] not in seen and payload["topic"] == "traffic":
                    seen.add(measured["zone"])
                    record = _native(measured)
                    zones_state.append(record)
                    append_jsonl(LIVE / "actuals.jsonl", record)
            producer.flush()
            rotate_jsonl(LIVE / "actuals.jsonl")
            active = []
            for scenario in list(generator.scenarios):
                if scenario["start"] <= now < scenario["end"]:
                    active.append(
                        {
                            "type": scenario["type"],
                            "zone": scenario["zone"],
                            "end": iso(scenario["end"]),
                        }
                    )
            atomic_write_json(
                LIVE / "latest.json",
                {
                    "updated_at": iso(now),
                    "tick_seconds": state["tick"],
                    "published": state["published"],
                    "seed": SEED,
                    "scenarios": active,
                    "zones": zones_state,
                },
            )
            atomic_write_json(
                LIVE / "health_simulator.json",
                {"updated_at": iso(now), "published": state["published"], "tick_seconds": state["tick"]},
            )
            remaining = state["tick"] - (time.time() - started)
            if remaining > 0:
                time.sleep(remaining)
    except KeyboardInterrupt:
        LOG.info("Arrêt du simulateur")
    finally:
        stop.set()
        producer.flush()
        producer.close()


if __name__ == "__main__":
    main()
