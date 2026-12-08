"""Entraîne la prévision de congestion et Isolation Forest.

Le découpage est temporel : les 80 % les plus anciens servent à apprendre,
les 20 % les plus récents à mesurer MAE et RMSE. Jamais de mélange aléatoire.
Un modèle n'est conservé que s'il bat la baseline « dernière valeur ».
"""

from __future__ import annotations

import argparse
import json
import sys
from pathlib import Path

import joblib
import numpy as np
import pandas as pd
from sklearn.ensemble import IsolationForest
from sklearn.metrics import mean_absolute_error, mean_squared_error
from xgboost import XGBRegressor

ROOT = Path(__file__).resolve().parents[1]
if str(ROOT) not in sys.path:
    sys.path.insert(0, str(ROOT))

from common.anomaly import evaluate_detector
from common.features import IFOREST_FEATURES, feature_columns
from common.generator import generate_history
from common.zones import load_zones


def build_profile(frame: pd.DataFrame) -> dict[str, float]:
    usable = frame.dropna(subset=["congestion"]).copy()
    usable["weekend"] = (usable["ts"].dt.weekday >= 5).astype(int)
    usable["bucket"] = (usable["ts"].dt.hour * 60 + usable["ts"].dt.minute) // 10
    grouped = usable.groupby(["zone", "weekend", "bucket"])["congestion"].mean()
    return {f"{zone}|{int(weekend)}|{int(bucket)}": float(value) for (zone, weekend, bucket), value in grouped.items()}


def apply_profile(frame: pd.DataFrame, profile: dict[str, float]) -> pd.DataFrame:
    default = float(np.mean(list(profile.values()))) if profile else 0.35
    now_keys = []
    ahead_keys = []
    for zone, ts in zip(frame["zone"], frame["ts"]):
        moment = ts.to_pydatetime()
        ahead = moment + pd.Timedelta(minutes=15)
        now_keys.append(f"{zone}|{int(moment.weekday() >= 5)}|{(moment.hour * 60 + moment.minute) // 10}")
        ahead_keys.append(f"{zone}|{int(ahead.weekday() >= 5)}|{(ahead.hour * 60 + ahead.minute) // 10}")
    out = frame.copy()
    out["profile_now"] = [float(profile.get(key, default)) for key in now_keys]
    out["profile_ahead"] = [float(profile.get(key, default)) for key in ahead_keys]
    return out


def add_supervised_columns(frame: pd.DataFrame, zones: list[dict], step_minutes: int = 1) -> pd.DataFrame:
    out = frame.sort_values(["zone", "ts"]).copy()
    shift_1 = max(1, int(round(1 / step_minutes)))
    shift_5 = max(1, int(round(5 / step_minutes)))
    shift_15 = max(1, int(round(15 / step_minutes)))
    grouped = out.groupby("zone", group_keys=False)
    out["lag_load_1"] = grouped["congestion"].shift(shift_1)
    out["lag_load_5"] = grouped["congestion"].shift(shift_5)
    out["lag_load_15"] = grouped["congestion"].shift(shift_15)
    out["lag_speed_15"] = grouped["avg_speed_kmh"].shift(shift_15)
    out["load"] = out["congestion"]
    out["trend_15"] = out["load"] - out["lag_load_15"]
    out["target"] = grouped["congestion"].shift(-shift_15)
    hour = out["ts"].dt.hour + out["ts"].dt.minute / 60 + out["ts"].dt.second / 3600
    angle = 2 * np.pi * hour / 24
    out["hour_sin"] = np.sin(angle)
    out["hour_cos"] = np.cos(angle)
    out["dow"] = out["ts"].dt.weekday.astype(float)
    out["is_weekend"] = (out["dow"] >= 5).astype(float)
    out["free_flow"] = out["free_flow_kmh"].astype(float)
    out["capacity"] = out["capacity"].astype(float)
    for zone in zones:
        out[f"z_{zone['id']}"] = (out["zone_id"] == zone["id"]).astype(float)
    return out


def train(
    days: int = 14,
    seed: int = 42,
    output: Path | None = None,
    n_estimators: int = 180,
) -> dict:
    output = Path(output) if output else ROOT / "models"
    output.mkdir(parents=True, exist_ok=True)
    zones = load_zones()
    print(f"Génération de {days} jours d'historique (seed={seed})...")
    history, _journal = generate_history(days=days, seed=seed, incidents=True)
    supervised = add_supervised_columns(history, zones)
    cutoff = supervised["ts"].quantile(0.8)
    profile = build_profile(supervised[supervised["ts"] < cutoff])
    supervised = apply_profile(supervised, profile)
    columns = feature_columns(zones)
    usable = supervised.dropna(subset=columns + ["target", "avg_speed_kmh", "vehicle_count"]).copy()
    train_df = usable[usable["ts"] < cutoff]
    test_df = usable[usable["ts"] >= cutoff]
    if len(train_df) < 100 or len(test_df) < 50:
        raise RuntimeError("Pas assez de lignes après le découpage temporel.")

    model = XGBRegressor(
        n_estimators=n_estimators,
        max_depth=5,
        learning_rate=0.08,
        subsample=0.9,
        colsample_bytree=0.9,
        min_child_weight=3,
        objective="reg:squarederror",
        random_state=seed,
        n_jobs=4,
    )
    model.fit(train_df[columns].to_numpy(), train_df["target"].to_numpy())
    predicted = model.predict(test_df[columns].to_numpy())
    actual = test_df["target"].to_numpy()
    baseline = test_df["load"].to_numpy()
    mae = float(mean_absolute_error(actual, predicted))
    rmse = float(mean_squared_error(actual, predicted) ** 0.5)
    baseline_mae = float(mean_absolute_error(actual, baseline))
    baseline_rmse = float(mean_squared_error(actual, baseline) ** 0.5)
    beats = mae < baseline_mae and rmse < baseline_rmse

    normal = train_df[(train_df[list(supervised.columns.intersection({
        "incident_accident", "incident_pollution", "incident_panne", "incident_event"
    }))] == 0).all(axis=1)].dropna(subset=IFOREST_FEATURES)
    iforest = IsolationForest(
        n_estimators=200,
        contamination=0.02,
        max_samples=min(4096, max(256, len(normal))),
        random_state=seed,
        n_jobs=2,
    )
    iforest.fit(normal[IFOREST_FEATURES].to_numpy())
    scores = iforest.decision_function(normal[IFOREST_FEATURES].to_numpy())
    threshold = float(np.quantile(scores, 0.005))

    test_history = history[history["ts"] >= cutoff]
    anomaly = evaluate_detector(test_history)
    importances = sorted(
        zip(columns, [float(value) for value in model.feature_importances_]),
        key=lambda item: item[1],
        reverse=True,
    )[:8]

    metrics = {
        "days": days,
        "seed": seed,
        "train_rows": int(len(train_df)),
        "test_rows": int(len(test_df)),
        "split": "temporel 80/20, sans mélange aléatoire",
        "prediction": {
            "model": "XGBoost",
            "mae": round(mae, 4),
            "rmse": round(rmse, 4),
            "baseline_mae": round(baseline_mae, 4),
            "baseline_rmse": round(baseline_rmse, 4),
            "beats_baseline": beats,
            "top_features": [{"name": name, "importance": round(score, 4)} for name, score in importances],
        },
        "anomaly": anomaly,
        "iforest": {
            "contamination": 0.02,
            "threshold": threshold,
            "trained_on_normal_rows": int(len(normal)),
        },
    }
    if not beats:
        metrics["warning"] = "Le modèle ne bat pas la baseline : il n'est pas retenu comme meilleur qu'elle."

    model.save_model(output / "congestion.json")
    joblib.dump(iforest, output / "iforest.joblib")
    (output / "feature_columns.json").write_text(json.dumps(columns, indent=2), encoding="utf-8")
    (output / "profile.json").write_text(json.dumps(profile), encoding="utf-8")
    (output / "iforest_meta.json").write_text(
        json.dumps({"threshold": threshold, "features": IFOREST_FEATURES}, indent=2),
        encoding="utf-8",
    )
    (output / "metrics.json").write_text(json.dumps(metrics, indent=2, ensure_ascii=False), encoding="utf-8")
    print(json.dumps(metrics["prediction"], indent=2, ensure_ascii=False))
    print(json.dumps({k: anomaly[k] for k in ("precision", "recall", "f1", "median_delay_min")}, indent=2))
    if not beats:
        raise SystemExit(2)
    return metrics


def main() -> None:
    parser = argparse.ArgumentParser(description="Entraîne les modèles TunisPulse")
    parser.add_argument("--days", type=int, default=14)
    parser.add_argument("--seed", type=int, default=42)
    parser.add_argument("--trees", type=int, default=180)
    parser.add_argument("--output", type=Path, default=ROOT / "models")
    args = parser.parse_args()
    train(days=args.days, seed=args.seed, output=args.output, n_estimators=args.trees)


if __name__ == "__main__":
    main()
