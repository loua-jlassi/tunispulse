"""Règles de nettoyage partagées par les tests et le job Spark.

Les seuils sont volontairement identiques des deux côtés : un événement
rejeté ici est aussi filtré dans `spark_jobs/streaming_job.py`.
"""

from __future__ import annotations

SPEED_MIN = 0.0
SPEED_MAX = 160.0
VEHICLE_MIN = 0.0
VEHICLE_MAX = 3000.0
PM_MIN = 0.0
PM_MAX = 400.0
TEMP_MIN = -5.0
TEMP_MAX = 55.0


def _in_range(value, low: float, high: float) -> bool:
    if value is None:
        return False
    try:
        number = float(value)
    except (TypeError, ValueError):
        return False
    return low <= number <= high


def valid_traffic(row: dict) -> bool:
    if not row.get("zone") or not row.get("ts") or not row.get("event_id"):
        return False
    return _in_range(row.get("avg_speed_kmh"), SPEED_MIN, SPEED_MAX) and _in_range(
        row.get("vehicle_count"), VEHICLE_MIN, VEHICLE_MAX
    )


def valid_air(row: dict) -> bool:
    if not row.get("zone") or not row.get("ts"):
        return False
    return (
        _in_range(row.get("pm25"), PM_MIN, PM_MAX)
        and _in_range(row.get("pm10"), PM_MIN, PM_MAX)
        and _in_range(row.get("no2"), PM_MIN, PM_MAX)
    )


def valid_weather(row: dict) -> bool:
    if not row.get("zone") or not row.get("ts"):
        return False
    rain = row.get("rain_mm")
    wind = row.get("wind_kmh")
    if rain is None or wind is None:
        return False
    return _in_range(row.get("temp_c"), TEMP_MIN, TEMP_MAX) and float(rain) >= 0 and float(wind) >= 0


def dedup_events(events: list[dict], id_field: str = "event_id") -> list[dict]:
    seen: set[str] = set()
    kept: list[dict] = []
    for event in events:
        identity = event.get(id_field)
        if not identity or identity in seen:
            continue
        seen.add(identity)
        kept.append(event)
    return kept
