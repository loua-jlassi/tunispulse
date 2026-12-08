"""Chargement des modèles et prévision à +15 minutes."""

from __future__ import annotations

import json
from collections import defaultdict
from datetime import datetime, timedelta
from pathlib import Path

import joblib
import numpy as np
from xgboost import XGBRegressor

from common.features import feature_vector
from common.timeutil import iso, parse_iso


def model_dir(path: str | Path | None = None) -> Path:
    if path:
        return Path(path)
    return Path(__file__).resolve().parents[1] / "models"


def load_artifacts(path: str | Path | None = None):
    folder = model_dir(path)
    model = XGBRegressor()
    model.load_model(folder / "congestion.json")
    columns = json.loads((folder / "feature_columns.json").read_text(encoding="utf-8"))
    profile = json.loads((folder / "profile.json").read_text(encoding="utf-8"))
    iforest = joblib.load(folder / "iforest.joblib")
    meta = json.loads((folder / "iforest_meta.json").read_text(encoding="utf-8"))
    return {
        "model": model,
        "columns": columns,
        "profile": profile,
        "iforest": iforest,
        "iforest_threshold": float(meta["threshold"]),
    }


def score_one(record: dict, history: list[tuple], artifacts) -> float | None:
    if artifacts is None or record.get("congestion") is None:
        return None
    vector = feature_vector(record, artifacts["columns"], artifacts["profile"], history)
    predicted = float(artifacts["model"].predict(np.asarray(vector).reshape(1, -1))[0])
    return max(0.0, min(1.0, predicted))


def iforest_score(record: dict, artifacts) -> float | None:
    if artifacts is None or record.get("congestion") is None:
        return None
    from common.features import iforest_vector

    vector = np.asarray(iforest_vector(record), dtype=np.float32).reshape(1, -1)
    return float(artifacts["iforest"].decision_function(vector)[0])


def forecast_rows(rows: list[dict], artifacts) -> list[dict]:
    """Prévoit la congestion à t+15 et place le point sur l'horodatage cible."""
    grouped: dict[str, list[dict]] = defaultdict(list)
    for row in rows:
        grouped[row["zone"]].append(row)
    output = []
    for zone, items in grouped.items():
        items.sort(key=lambda item: item["ts"])
        history: list[tuple] = []
        for item in items:
            ts = item["ts"]
            if not isinstance(ts, datetime):
                ts = parse_iso(str(ts))
            congestion = item.get("congestion")
            speed = item.get("avg_speed_kmh")
            if congestion is None or speed is None:
                continue
            record = dict(item)
            record["ts"] = ts
            record["congestion"] = float(congestion)
            record["avg_speed_kmh"] = float(speed)
            predicted = score_one(record, history, artifacts)
            if predicted is None:
                continue
            output.append(
                {
                    "ts": iso(ts + timedelta(minutes=15)),
                    "issued_at": iso(ts),
                    "zone": zone,
                    "prediction": round(predicted, 4),
                }
            )
            history.append((ts, float(congestion), float(speed)))
    return output
