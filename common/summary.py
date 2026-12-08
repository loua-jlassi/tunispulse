"""Résumé en français construit à partir des agrégats, sans appel à un LLM externe."""

from __future__ import annotations


def _value(zone: dict, *names):
    for name in names:
        if zone.get(name) is not None:
            return zone[name]
    return None


def summarize(zones: list[dict], alerts: list[dict]) -> str:
    measured = [zone for zone in zones if _value(zone, "congestion") is not None]
    if not measured:
        return "Pas encore de mesure exploitable. Le simulateur vient de démarrer ou des capteurs sont muets."
    worst = max(measured, key=lambda zone: _value(zone, "congestion"))
    mean_cong = sum(_value(zone, "congestion") for zone in measured) / len(measured)
    speeds = [_value(zone, "avg_speed_kmh", "speed") for zone in measured]
    speeds = [speed for speed in speeds if speed is not None]
    mean_speed = sum(speeds) / len(speeds) if speeds else 0
    pm_values = [_value(zone, "pm25") for zone in zones]
    pm_values = [value for value in pm_values if value is not None]
    mean_pm = sum(pm_values) / len(pm_values) if pm_values else None
    if mean_cong >= 0.72:
        traffic = "le trafic est fortement congestionné"
    elif mean_cong >= 0.45:
        traffic = "le trafic est dense"
    else:
        traffic = "le trafic est fluide"
    sentence = (
        f"Sur le Grand Tunis, {traffic}. "
        f"Vitesse moyenne {mean_speed:.0f} km/h. "
        f"Zone la plus chargée : {worst['zone']} ({_value(worst, 'congestion') * 100:.0f} %)."
    )
    if mean_pm is not None:
        air = "dégradée" if mean_pm >= 55 else "acceptable"
        sentence += f" Qualité de l'air {air} (PM2.5 moyen {mean_pm:.0f} µg/m³)."
    if alerts:
        names = ", ".join(sorted({alert.get("zone", "") for alert in alerts if alert.get("zone")}))
        sentence += f" {len(alerts)} alerte(s) récente(s), notamment sur {names}."
    else:
        sentence += " Aucune alerte active."
    return sentence
