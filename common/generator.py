"""Générateur physique du Grand Tunis.

La même fonction sert l'historique d'entraînement et le flux temps réel.
Les scénarios (accident, pluie, pollution, panne, événement, heure de pointe)
modifient un état de base horaire, puis un bruit gaussien reproductible.
"""

from __future__ import annotations

import math
import threading
from datetime import datetime, timedelta, timezone

import numpy as np
import pandas as pd

from common.timeutil import iso
from common.zones import load_zones

SCENARIO_TYPES = (
    "accident",
    "pluie",
    "pollution",
    "panne_capteur",
    "evenement_local",
    "heure_de_pointe",
)

CITYWIDE = {"pluie", "heure_de_pointe"}


def _clamp(value: float, low: float, high: float) -> float:
    return max(low, min(high, value))


def _gauss(hour: float, center: float, width: float) -> float:
    return math.exp(-0.5 * ((hour - center) / width) ** 2)


def expected_load(hour: float, weekend: bool, profile: str, ramadan: bool = False) -> float:
    """Part de la capacité utilisée, avant scénario. 1.0 = zone saturée."""
    if ramadan and not weekend:
        base = (
            0.10
            + 0.78 * _gauss(hour, 16.7, 0.95)
            + 0.5 * _gauss(hour, 22.0, 1.15)
            + 0.12 * _gauss(hour, 10.0, 1.4)
        )
        return _clamp(base, 0.05, 1.15)

    if profile == "business":
        if weekend:
            return _clamp(0.08 + 0.28 * _gauss(hour, 16.0, 2.4), 0.05, 0.7)
        return _clamp(
            0.07
            + 0.9 * _gauss(hour, 8.05, 0.75)
            + 0.98 * _gauss(hour, 17.55, 0.95)
            + 0.2 * _gauss(hour, 12.4, 1.5),
            0.05,
            1.2,
        )
    if profile == "residential":
        if weekend:
            return _clamp(0.1 + 0.38 * _gauss(hour, 11.5, 2.0) + 0.28 * _gauss(hour, 18.0, 1.6), 0.05, 0.85)
        return _clamp(
            0.07 + 0.72 * _gauss(hour, 7.55, 0.65) + 0.88 * _gauss(hour, 18.15, 0.95),
            0.05,
            1.15,
        )
    if profile == "coastal":
        if weekend:
            return _clamp(0.08 + 0.95 * _gauss(hour, 15.6, 2.0), 0.05, 1.15)
        return _clamp(
            0.06 + 0.42 * _gauss(hour, 8.3, 0.85) + 0.72 * _gauss(hour, 17.8, 1.2),
            0.05,
            1.1,
        )
    if weekend:
        return _clamp(0.05 + 0.22 * _gauss(hour, 17.0, 2.0), 0.04, 0.6)
    return _clamp(
        0.09 + 0.58 * _gauss(hour, 8.0, 1.15) + 0.62 * _gauss(hour, 16.4, 1.45),
        0.05,
        1.05,
    )


def congestion_index(vehicles: float | None, capacity: float, speed: float | None, free_flow: float) -> float | None:
    if vehicles is None or speed is None or capacity <= 0 or free_flow <= 0:
        return None
    load_ratio = min(1.5, float(vehicles) / float(capacity))
    slow = min(1.0, max(0.0, 1.0 - float(speed) / float(free_flow)))
    return float(_clamp(0.62 * load_ratio + 0.38 * slow, 0.0, 1.0))


def _hour_float(ts: datetime) -> float:
    return ts.hour + ts.minute / 60 + ts.second / 3600


def _seasonal_temp(ts: datetime, rng: np.random.Generator) -> float:
    # Hiver tunisien autour de 12–18 °C, amplitude journalière légère.
    month_base = {12: 14, 1: 12, 2: 13, 3: 15, 4: 18, 5: 22, 6: 26, 7: 29, 8: 30, 9: 27, 10: 23, 11: 18}
    base = month_base.get(ts.month, 18)
    hour = _hour_float(ts)
    daily = 3.2 * math.sin((hour - 9) / 24 * 2 * math.pi)
    return base + daily + float(rng.normal(0, 0.25))


def base_measures(zone: dict, ts: datetime, rng: np.random.Generator, ramadan: bool = False) -> dict:
    """État sans scénario. Consomme toujours le même nombre de tirages aléatoires."""
    weekend = ts.weekday() >= 5
    load = expected_load(_hour_float(ts), weekend, zone["profile"], ramadan=ramadan)
    noise_v = float(rng.normal(0, 0.035))
    noise_s = float(rng.normal(0, 1.8))
    noise_pm = float(rng.normal(0, 1.2))
    noise_pm10 = float(rng.normal(0, 1.0))
    noise_no2 = float(rng.normal(0, 0.8))
    wind = float(_clamp(8 + rng.normal(0, 3), 1, 45))
    temp = _seasonal_temp(ts, rng)
    rain = 0.0

    vehicles = zone["capacity"] * load * (1 + noise_v)
    vehicles = float(_clamp(vehicles, 1, zone["capacity"] * 1.8))
    free_flow = zone["free_flow_kmh"]
    speed = free_flow * (1.08 - 0.74 * min(load, 1.25)) + noise_s
    speed = float(_clamp(speed, 8, free_flow + 8))
    pm25 = 8 + 30 * min(load, 1.2) + max(0, 18 - wind) * 0.15 + noise_pm
    pm25 = float(_clamp(pm25, 4, 80))
    pm10 = float(_clamp(pm25 * 1.32 + noise_pm10, 5, 120))
    no2 = float(_clamp(10 + 0.35 * pm25 + noise_no2, 4, 90))
    load_index = congestion_index(vehicles, zone["capacity"], speed, free_flow)
    return {
        "vehicle_count": vehicles,
        "avg_speed_kmh": speed,
        "pm25": pm25,
        "pm10": pm10,
        "no2": no2,
        "temp_c": float(temp),
        "rain_mm": rain,
        "wind_kmh": wind,
        "load": load,
        "congestion": load_index,
    }


def apply_scenarios(measures: dict, zone: dict, scenarios: list[dict]) -> dict:
    """Applique les scénarios actifs. Ne consomme pas de hasard."""
    out = dict(measures)
    flags = {
        "incident_accident": 0,
        "incident_pollution": 0,
        "incident_panne": 0,
        "incident_event": 0,
    }
    active = []
    for scenario in scenarios:
        if scenario["type"] not in SCENARIO_TYPES:
            continue
        active.append(scenario["type"])
        kind = scenario["type"]
        if kind == "accident":
            out["avg_speed_kmh"] = float(out["avg_speed_kmh"]) * 0.30
            out["vehicle_count"] = float(out["vehicle_count"]) * 1.12
            flags["incident_accident"] = 1
        elif kind == "pluie":
            out["rain_mm"] = max(float(out["rain_mm"]), 9.0)
            out["avg_speed_kmh"] = float(out["avg_speed_kmh"]) * 0.70
            out["wind_kmh"] = max(float(out["wind_kmh"]), 22.0)
            out["pm25"] = float(out["pm25"]) * 0.82
        elif kind == "pollution":
            out["pm25"] = float(out["pm25"]) + 95.0
            out["pm10"] = float(out["pm10"]) + 110.0
            out["no2"] = float(out["no2"]) + 35.0
            flags["incident_pollution"] = 1
        elif kind == "evenement_local":
            out["vehicle_count"] = float(out["vehicle_count"]) * 2.05
            out["avg_speed_kmh"] = float(out["avg_speed_kmh"]) * 0.72
            flags["incident_event"] = 1
        elif kind == "heure_de_pointe":
            forced = max(float(out["load"]), 1.0)
            out["load"] = forced
            out["vehicle_count"] = float(zone["capacity"]) * forced
            free_flow = zone["free_flow_kmh"]
            out["avg_speed_kmh"] = float(_clamp(free_flow * (1.08 - 0.74 * min(forced, 1.25)), 8, free_flow))

    if "panne_capteur" in active:
        mode = "null"
        for scenario in scenarios:
            if scenario["type"] == "panne_capteur":
                mode = scenario.get("mode") or "null"
        flags["incident_panne"] = 1
        if mode == "aberrant":
            out["avg_speed_kmh"] = 240.0
            out["vehicle_count"] = -5.0
        elif mode == "frozen":
            # La valeur figée est posée par TunisGenerator, qui mémorise le dernier relevé.
            out["_freeze"] = True
        else:
            out["avg_speed_kmh"] = None
            out["vehicle_count"] = None
        if mode != "frozen":
            out["congestion"] = None

    if out["avg_speed_kmh"] is not None:
        out["avg_speed_kmh"] = float(_clamp(out["avg_speed_kmh"], 0, 260))
    if out["vehicle_count"] is not None:
        out["vehicle_count"] = float(max(-5, out["vehicle_count"]))
    out["pm25"] = float(_clamp(out["pm25"], 0, 350))
    out["pm10"] = float(_clamp(out["pm10"], 0, 400))
    out["no2"] = float(_clamp(out["no2"], 0, 200))
    if out["avg_speed_kmh"] is not None and out["vehicle_count"] is not None and "panne_capteur" not in active:
        out["congestion"] = congestion_index(
            out["vehicle_count"], zone["capacity"], out["avg_speed_kmh"], zone["free_flow_kmh"]
        )
    elif "panne_capteur" not in active:
        out["congestion"] = congestion_index(
            out["vehicle_count"], zone["capacity"], out["avg_speed_kmh"], zone["free_flow_kmh"]
        )
    out["scenarios"] = active
    out.update(flags)
    return out


class TunisGenerator:
    def __init__(self, zones: list[dict] | None = None, seed: int = 42, ramadan: bool = False):
        self.zones = zones if zones is not None else load_zones()
        self.seed = seed
        self.ramadan = ramadan
        self.rng = np.random.default_rng(seed)
        self.scenarios: list[dict] = []
        self._lock = threading.Lock()
        self._frozen: dict[str, tuple[float, float]] = {}
        self.seq = 0

    def active_scenarios(self, ts: datetime, zone: dict) -> list[dict]:
        with self._lock:
            current = list(self.scenarios)
        selected = []
        for scenario in current:
            if not (scenario["start"] <= ts < scenario["end"]):
                continue
            target = scenario["zone"]
            if target in ("*", "all") or target in (zone["id"], zone["name"]):
                selected.append(scenario)
        return selected

    def start_scenario(
        self,
        kind: str,
        zone: str,
        start: datetime,
        duration_sec: int = 180,
        mode: str | None = None,
    ) -> dict:
        if kind in CITYWIDE:
            zone = "*"
        scenario = {
            "type": kind,
            "zone": zone,
            "start": start,
            "end": start + timedelta(seconds=duration_sec),
            "mode": mode or ("null" if kind == "panne_capteur" else None),
        }
        with self._lock:
            self.scenarios = [
                item
                for item in self.scenarios
                if not (item["type"] == kind and item["zone"] == zone and item["end"] > start)
            ]
            self.scenarios.append(scenario)
        return scenario

    def stop_all(self, now: datetime | None = None) -> None:
        now = now or datetime.now(timezone.utc)
        with self._lock:
            for item in self.scenarios:
                if item["end"] > now:
                    item["end"] = now

    def expire(self, now: datetime) -> None:
        with self._lock:
            self.scenarios = [item for item in self.scenarios if item["end"] > now]

    def clear_frozen(self) -> None:
        self._frozen.clear()

    def measure_zone(self, zone: dict, ts: datetime) -> dict:
        base = base_measures(zone, ts, self.rng, ramadan=self.ramadan)
        scenarios = self.active_scenarios(ts, zone)
        measured = apply_scenarios(base, zone, scenarios)
        if measured.pop("_freeze", False):
            cached = self._frozen.get(zone["id"])
            if cached is None:
                cached = (base["avg_speed_kmh"], base["vehicle_count"])
                self._frozen[zone["id"]] = cached
            measured["avg_speed_kmh"], measured["vehicle_count"] = cached
            measured["congestion"] = congestion_index(
                cached[1], zone["capacity"], cached[0], zone["free_flow_kmh"]
            )
        else:
            self._frozen.pop(zone["id"], None)
        measured["zone"] = zone["name"]
        measured["zone_id"] = zone["id"]
        measured["lat"] = zone["lat"]
        measured["lon"] = zone["lon"]
        measured["capacity"] = zone["capacity"]
        measured["free_flow_kmh"] = zone["free_flow_kmh"]
        measured["profile"] = zone["profile"]
        measured["ts"] = ts
        return measured

    def sample(self, ts: datetime) -> list[dict]:
        return [self.measure_zone(zone, ts) for zone in self.zones]

    def messages(self, ts: datetime) -> list[dict]:
        """Messages Kafka traffic / air_quality / weather pour toutes les zones."""
        payloads = []
        for measured in self.sample(ts):
            self.seq += 1
            stamp = iso(ts)
            stamp_ms = int(ts.timestamp() * 1000)
            zone_name = measured["zone"]
            common = {
                "ts": stamp,
                "ts_ms": stamp_ms,
                "zone": zone_name,
                "lat": measured["lat"],
                "lon": measured["lon"],
            }
            traffic = {
                **common,
                "event_id": f"{measured['zone_id']}-t-{self.seq}",
                "vehicle_count": _round(measured["vehicle_count"]),
                "avg_speed_kmh": _round(measured["avg_speed_kmh"]),
                "sensor_id": f"CAP-{measured['zone_id']}-01",
            }
            air = {
                "event_id": f"{measured['zone_id']}-a-{self.seq}",
                "ts": stamp,
                "ts_ms": stamp_ms,
                "zone": zone_name,
                "pm25": _round(measured["pm25"]),
                "pm10": _round(measured["pm10"]),
                "no2": _round(measured["no2"]),
            }
            weather = {
                "event_id": f"{measured['zone_id']}-w-{self.seq}",
                "ts": stamp,
                "ts_ms": stamp_ms,
                "zone": zone_name,
                "temp_c": _round(measured["temp_c"]),
                "rain_mm": _round(measured["rain_mm"]),
                "wind_kmh": _round(measured["wind_kmh"]),
            }
            payloads.append({"topic": "traffic", "key": zone_name, "value": traffic, "measured": measured})
            payloads.append({"topic": "air_quality", "key": zone_name, "value": air, "measured": measured})
            payloads.append({"topic": "weather", "key": zone_name, "value": weather, "measured": measured})
        return payloads


def _round(value):
    if value is None:
        return None
    return round(float(value), 3)


def _schedule_incidents(start: datetime, days: int, zones: list[dict], rng: np.random.Generator) -> list[dict]:
    scenarios: list[dict] = []
    zone_ids = [zone["id"] for zone in zones]
    rades = "rades" if "rades" in zone_ids else zone_ids[0]

    def add(kind: str, zone: str, when: datetime, minutes: int, mode: str | None = None) -> None:
        scenarios.append(
            {
                "type": kind,
                "zone": zone,
                "start": when,
                "end": when + timedelta(minutes=minutes),
                "mode": mode,
            }
        )

    for day in range(days):
        origin = start + timedelta(days=day)
        for _ in range(2):
            zone = zone_ids[int(rng.integers(0, len(zone_ids)))]
            minute = int(rng.integers(7 * 60, 19 * 60))
            when = origin + timedelta(minutes=minute)
            add("accident", zone, when, 25)
        zone = zone_ids[int(rng.integers(0, len(zone_ids)))]
        add("pollution", zone, origin + timedelta(minutes=int(rng.integers(8 * 60, 18 * 60))), 40)
        zone = zone_ids[int(rng.integers(0, len(zone_ids)))]
        add("panne_capteur", zone, origin + timedelta(minutes=int(rng.integers(9 * 60, 17 * 60))), 20, "null")
        add("evenement_local", rades, origin + timedelta(minutes=int(rng.integers(17 * 60, 20 * 60))), 50)
        add("pluie", "*", origin + timedelta(minutes=int(rng.integers(6 * 60, 16 * 60))), 80)
    return scenarios


def generate_history(
    days: int = 14,
    step_minutes: int = 1,
    seed: int = 42,
    start: datetime | None = None,
    end: datetime | None = None,
    zones: list[dict] | None = None,
    incidents: bool = True,
    ramadan: bool = False,
) -> tuple[pd.DataFrame, list[dict]]:
    """Historique minute par minute. `incidents=False` sert au préchauffage du dashboard."""
    zones = zones if zones is not None else load_zones()
    if start is None:
        start = datetime(2026, 11, 16, 0, 0, tzinfo=timezone.utc)
    else:
        if start.tzinfo is None:
            start = start.replace(tzinfo=timezone.utc)
        start = start.astimezone(timezone.utc).replace(second=0, microsecond=0)
    if end is None:
        end = start + timedelta(days=days)
    rng = np.random.default_rng(seed)
    scheduled = _schedule_incidents(start, max(days, 1), zones, rng) if incidents else []
    generator = TunisGenerator(zones=zones, seed=seed + 17, ramadan=ramadan)
    generator.scenarios = scheduled
    rows = []
    cursor = start
    step = timedelta(minutes=step_minutes)
    while cursor < end:
        rows.extend(generator.sample(cursor))
        cursor += step
    frame = pd.DataFrame(rows)
    if not frame.empty:
        frame["ts"] = pd.to_datetime(frame["ts"], utc=True)
    journal = [
        {
            "type": item["type"],
            "zone": item["zone"],
            "start": iso(item["start"]),
            "end": iso(item["end"]),
            "source": "history",
        }
        for item in scheduled
    ]
    return frame, journal
