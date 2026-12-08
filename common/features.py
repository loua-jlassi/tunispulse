"""Variables du modèle de congestion. Le même vecteur est utilisé à l'entraînement et dans Spark."""

from __future__ import annotations

import math
from datetime import datetime, timedelta

import numpy as np

IFOREST_FEATURES = ["avg_speed_kmh", "vehicle_count", "pm25", "load", "hour_sin", "hour_cos"]


def feature_columns(zones: list[dict]) -> list[str]:
    columns = [f"z_{zone['id']}" for zone in zones]
    columns.extend(
        [
            "capacity",
            "free_flow",
            "hour_sin",
            "hour_cos",
            "dow",
            "is_weekend",
            "vehicle_count",
            "avg_speed_kmh",
            "pm25",
            "rain_mm",
            "temp_c",
            "wind_kmh",
            "load",
            "lag_load_1",
            "lag_load_5",
            "lag_load_15",
            "lag_speed_15",
            "trend_15",
            "profile_now",
            "profile_ahead",
        ]
    )
    return columns


def profile_key(zone: str, ts: datetime, ahead_min: int = 0) -> str:
    target = ts + timedelta(minutes=ahead_min)
    weekend = 1 if target.weekday() >= 5 else 0
    bucket = (target.hour * 60 + target.minute) // 10
    return f"{zone}|{weekend}|{bucket}"


def time_features(ts: datetime) -> dict[str, float]:
    hour = ts.hour + ts.minute / 60 + ts.second / 3600
    angle = 2 * math.pi * hour / 24
    return {
        "hour_sin": math.sin(angle),
        "hour_cos": math.cos(angle),
        "dow": float(ts.weekday()),
        "is_weekend": 1.0 if ts.weekday() >= 5 else 0.0,
    }


def _lag(history: list[tuple], ts: datetime, minutes: int, index: int):
    if not history:
        return None
    target = ts - timedelta(minutes=minutes)
    chosen = None
    for item in history:
        if item[0] <= target:
            chosen = item
        else:
            break
    if chosen is None:
        return None
    if abs((chosen[0] - target).total_seconds()) > 180:
        return None
    return chosen[index]


def feature_vector(record: dict, columns: list[str], profile: dict, history: list[tuple]) -> np.ndarray:
    ts: datetime = record["ts"]
    congestion = float(record["congestion"])
    values = {column: 0.0 for column in columns}
    dummy = f"z_{record.get('zone_id')}"
    if dummy in values:
        values[dummy] = 1.0
    values["capacity"] = float(record.get("capacity") or 0)
    values["free_flow"] = float(record.get("free_flow_kmh") or record.get("free_flow") or 0)
    for key, value in time_features(ts).items():
        if key in values:
            values[key] = float(value)
    for key in ("vehicle_count", "avg_speed_kmh", "pm25", "rain_mm", "temp_c", "wind_kmh"):
        raw = record.get(key)
        values[key] = float(raw) if raw is not None else 0.0
    values["load"] = congestion
    lag1 = _lag(history, ts, 1, 1)
    lag5 = _lag(history, ts, 5, 1)
    lag15 = _lag(history, ts, 15, 1)
    speed15 = _lag(history, ts, 15, 2)
    values["lag_load_1"] = congestion if lag1 is None else float(lag1)
    values["lag_load_5"] = congestion if lag5 is None else float(lag5)
    values["lag_load_15"] = congestion if lag15 is None else float(lag15)
    values["lag_speed_15"] = float(record.get("avg_speed_kmh") or 0) if speed15 is None else float(speed15)
    values["trend_15"] = congestion - values["lag_load_15"]
    default_profile = 0.35
    if profile:
        default_profile = float(np.mean(list(profile.values())))
    values["profile_now"] = float(profile.get(profile_key(record["zone"], ts, 0), default_profile))
    values["profile_ahead"] = float(profile.get(profile_key(record["zone"], ts, 15), default_profile))
    return np.array([values[column] for column in columns], dtype=np.float32)


def iforest_vector(record: dict) -> list[float]:
    ts: datetime = record["ts"]
    clocks = time_features(ts)
    congestion = float(record["congestion"])
    mapping = {
        "avg_speed_kmh": float(record.get("avg_speed_kmh") or 0),
        "vehicle_count": float(record.get("vehicle_count") or 0),
        "pm25": float(record.get("pm25") or 0),
        "load": congestion,
        "hour_sin": clocks["hour_sin"],
        "hour_cos": clocks["hour_cos"],
    }
    return [mapping[name] for name in IFOREST_FEATURES]
