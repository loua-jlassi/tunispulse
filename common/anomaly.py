"""Détection d'anomalies par z-score glissant et règles métier.

Isolation Forest est appliqué en complément quand un modèle est fourni.
Les alertes opérationnelles restent typées (accident, pollution, panne, événement)
pour pouvoir calculer précision, rappel et F1 contre le journal des scénarios.
"""

from __future__ import annotations

from collections import deque
from datetime import datetime, timedelta

import numpy as np

FLAG_TO_TYPE = {
    "incident_accident": "accident",
    "incident_pollution": "pollution",
    "incident_panne": "panne_capteur",
    "incident_event": "evenement_local",
}

TYPE_LABELS = {
    "accident": "Accident",
    "pollution": "Pollution",
    "panne_capteur": "Panne capteur",
    "evenement_local": "Événement local",
    "anomalie": "Anomalie",
}


class ZoneMonitor:
    def __init__(self, cooldown_sec: int = 180):
        self.cooldown = cooldown_sec
        self.points: deque[tuple[datetime, float, float]] = deque(maxlen=180)
        self.null_since: datetime | None = None
        self.frozen_since: datetime | None = None
        self.last_pair: tuple[float, float] | None = None
        self.last_emit: dict[str, datetime] = {}

    def preload(self, samples: list[tuple[datetime, float | None, float | None]]) -> None:
        """Charge un historique sans émettre d'alerte (démarrage à chaud)."""
        for ts, speed, vehicles in samples:
            if speed is None or vehicles is None:
                continue
            self.points.append((ts, float(speed), float(vehicles)))
            self.last_pair = (round(float(speed), 4), round(float(vehicles), 4))

    def _emit(self, alerts: list[dict], ts: datetime, kind: str, gravite: str, message: str, score: float) -> None:
        previous = self.last_emit.get(kind)
        if previous is not None and (ts - previous).total_seconds() < self.cooldown:
            return
        self.last_emit[kind] = ts
        alerts.append(
            {
                "type": kind,
                "gravite": gravite,
                "message": message,
                "score": round(float(score), 3),
            }
        )

    def observe(
        self,
        ts: datetime,
        speed: float | None,
        vehicles: float | None,
        pm25: float | None = None,
        rain_mm: float | None = None,
        iforest_score: float | None = None,
        iforest_threshold: float | None = None,
    ) -> list[dict]:
        alerts: list[dict] = []
        if speed is None or vehicles is None:
            if self.null_since is None:
                self.null_since = ts
            self.frozen_since = None
            self.last_pair = None
        else:
            self.null_since = None
            pair = (round(float(speed), 4), round(float(vehicles), 4))
            if pair == self.last_pair:
                if self.frozen_since is None:
                    self.frozen_since = ts
            else:
                self.frozen_since = None
                self.last_pair = pair
            self.points.append((ts, float(speed), float(vehicles)))

        if self.null_since is not None and (ts - self.null_since).total_seconds() >= 10:
            self._emit(
                alerts,
                ts,
                "panne_capteur",
                "haute",
                "Valeurs absentes : panne de capteur probable.",
                0.9,
            )
        if self.frozen_since is not None and (ts - self.frozen_since).total_seconds() >= 16:
            self._emit(
                alerts,
                ts,
                "panne_capteur",
                "moyenne",
                "Valeurs figées : panne de capteur probable.",
                0.82,
            )
        if speed is not None and (float(speed) > 160 or float(speed) < 0):
            self._emit(alerts, ts, "panne_capteur", "haute", "Valeur de vitesse aberrante.", 0.95)
        if vehicles is not None and float(vehicles) < 0:
            self._emit(alerts, ts, "panne_capteur", "haute", "Comptage de véhicules aberrant.", 0.95)

        baseline = [item for item in self.points if (ts - item[0]).total_seconds() >= 30]
        baseline = [item for item in baseline if (ts - item[0]).total_seconds() <= 20 * 60]
        if speed is not None and len(baseline) >= 8:
            speeds = np.array([item[1] for item in baseline], dtype=float)
            vehs = np.array([item[2] for item in baseline], dtype=float)
            mu = float(speeds.mean())
            sigma = max(float(speeds.std()), 0.8)
            z_speed = (float(speed) - mu) / sigma
            ratio = float(speed) / mu if mu > 1 else 1.0
            rainy = (rain_mm or 0) >= 5
            rain_explains = rainy and ratio > 0.40
            if z_speed <= -2.5 and ratio <= 0.50 and float(speed) <= 28 and not rain_explains:
                gravite = "critique" if float(speed) < 14 else "haute"
                self._emit(
                    alerts,
                    ts,
                    "accident",
                    gravite,
                    f"Chute de vitesse à {float(speed):.0f} km/h (z={z_speed:.1f}).",
                    min(1.0, abs(z_speed) / 4),
                )
            mu_v = float(vehs.mean())
            sd_v = max(float(vehs.std()), 1.0)
            if vehicles is not None and mu_v > 1:
                z_veh = (float(vehicles) - mu_v) / sd_v
                if z_veh >= 3.0 and float(vehicles) >= mu_v * 1.65:
                    self._emit(
                        alerts,
                        ts,
                        "evenement_local",
                        "haute",
                        f"Afflux inhabituel : {float(vehicles):.0f} véhicules.",
                        min(1.0, z_veh / 5),
                    )
            if (
                iforest_score is not None
                and iforest_threshold is not None
                and iforest_score < iforest_threshold
                and z_speed <= -2.0
            ):
                self._emit(
                    alerts,
                    ts,
                    "anomalie",
                    "moyenne",
                    "Score Isolation Forest anormal, cohérent avec une chute de vitesse.",
                    0.7,
                )

        if pm25 is not None and float(pm25) >= 75:
            gravite = "critique" if float(pm25) >= 110 else "haute"
            self._emit(
                alerts,
                ts,
                "pollution",
                gravite,
                f"PM2.5 à {float(pm25):.0f} µg/m³.",
                min(1.0, float(pm25) / 150),
            )
        return alerts


def _intervals_from_flags(frame, zone: str, flag: str) -> list[tuple[datetime, datetime]]:
    subset = frame[frame["zone"] == zone].sort_values("ts")
    intervals = []
    start = None
    previous = None
    for row in subset.itertuples(index=False):
        active = int(getattr(row, flag) or 0) == 1
        ts = row.ts.to_pydatetime()
        if active and start is None:
            start = ts
        if not active and start is not None:
            intervals.append((start, previous))
            start = None
        previous = ts
    if start is not None and previous is not None:
        intervals.append((start, previous))
    return intervals


def evaluate_detector(frame, cooldown_sec: int = 180) -> dict:
    """Évalue ZoneMonitor sur un historique étiqueté par le simulateur."""
    alerts = []
    incidents = []
    for zone, subset in frame.groupby("zone"):
        monitor = ZoneMonitor(cooldown_sec=cooldown_sec)
        subset = subset.sort_values("ts")
        for row in subset.itertuples(index=False):
            ts = row.ts.to_pydatetime()
            found = monitor.observe(
                ts,
                None if pd_isna(row.avg_speed_kmh) else float(row.avg_speed_kmh),
                None if pd_isna(row.vehicle_count) else float(row.vehicle_count),
                None if pd_isna(row.pm25) else float(row.pm25),
                None if pd_isna(row.rain_mm) else float(row.rain_mm),
            )
            for alert in found:
                alerts.append({"ts": ts, "zone": zone, **alert})
        for flag, kind in FLAG_TO_TYPE.items():
            if flag not in subset.columns:
                continue
            for start, end in _intervals_from_flags(subset, zone, flag):
                incidents.append({"zone": zone, "type": kind, "start": start, "end": end})

    matched_incidents = 0
    delays = []
    true_alerts = 0
    for incident in incidents:
        hits = [
            alert
            for alert in alerts
            if alert["zone"] == incident["zone"]
            and alert["type"] == incident["type"]
            and incident["start"] - timedelta(minutes=2) <= alert["ts"] <= incident["end"] + timedelta(minutes=2)
        ]
        if hits:
            matched_incidents += 1
            first = min(hit["ts"] for hit in hits)
            delays.append(max(0.0, (first - incident["start"]).total_seconds() / 60))
    for alert in alerts:
        if alert["type"] == "anomalie":
            kinds = set(FLAG_TO_TYPE.values())
        else:
            kinds = {alert["type"]}
        hit = any(
            alert["zone"] == incident["zone"]
            and incident["type"] in kinds
            and incident["start"] - timedelta(minutes=2) <= alert["ts"] <= incident["end"] + timedelta(minutes=2)
            for incident in incidents
        )
        if hit:
            true_alerts += 1

    precision = true_alerts / len(alerts) if alerts else 0.0
    recall = matched_incidents / len(incidents) if incidents else 0.0
    f1 = 0.0 if precision + recall == 0 else 2 * precision * recall / (precision + recall)
    per_type = {}
    for kind in FLAG_TO_TYPE.values():
        typed = [incident for incident in incidents if incident["type"] == kind]
        detected = 0
        for incident in typed:
            if any(
                alert["zone"] == incident["zone"]
                and alert["type"] == kind
                and incident["start"] - timedelta(minutes=2) <= alert["ts"] <= incident["end"] + timedelta(minutes=2)
                for alert in alerts
            ):
                detected += 1
        per_type[kind] = {
            "incidents": len(typed),
            "detected": detected,
            "recall": round(detected / len(typed), 4) if typed else None,
        }
    return {
        "precision": round(precision, 4),
        "recall": round(recall, 4),
        "f1": round(f1, 4),
        "alerts": len(alerts),
        "incidents": len(incidents),
        "matched_incidents": matched_incidents,
        "median_delay_min": round(float(np.median(delays)), 2) if delays else None,
        "per_type": per_type,
    }


def pd_isna(value) -> bool:
    if value is None:
        return True
    try:
        return bool(value != value)  # NaN
    except Exception:
        return False
