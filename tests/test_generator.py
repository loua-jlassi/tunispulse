from datetime import datetime, timedelta, timezone

import numpy as np

from common.generator import apply_scenarios, expected_load, generate_history
from common.zones import load_zones


def test_ten_zones_cover_grand_tunis():
    zones = load_zones()
    assert len(zones) == 10
    names = {zone["name"] for zone in zones}
    assert {"Tunis Centre", "Lac 1", "Ariana", "La Marsa", "Radès", "Manouba"} <= names


def test_rush_hour_is_heavier_than_night():
    assert expected_load(8.0, False, "business") > 0.7
    assert expected_load(3.0, False, "business") < 0.2
    assert expected_load(8.0, False, "business") > expected_load(8.0, True, "business")


def test_accident_and_rain_effects():
    base = {
        "vehicle_count": 200.0,
        "avg_speed_kmh": 40.0,
        "pm25": 20.0,
        "pm10": 28.0,
        "no2": 15.0,
        "temp_c": 16.0,
        "rain_mm": 0.0,
        "wind_kmh": 10.0,
        "load": 0.5,
        "congestion": 0.4,
    }
    zone = {"capacity": 400, "free_flow_kmh": 50}
    accident = apply_scenarios(base, zone, [{"type": "accident"}])
    rain = apply_scenarios(base, zone, [{"type": "pluie"}])
    pollution = apply_scenarios(base, zone, [{"type": "pollution"}])
    assert accident["avg_speed_kmh"] == 12
    assert accident["incident_accident"] == 1
    assert rain["avg_speed_kmh"] == 28
    assert rain["rain_mm"] >= 9
    assert pollution["pm25"] > 100
    assert pollution["incident_pollution"] == 1


def test_history_is_reproducible_and_labeled():
    start = datetime(2026, 11, 16, tzinfo=timezone.utc)
    end = start + timedelta(hours=3)
    first, _ = generate_history(start=start, end=end, seed=5, incidents=False)
    second, _ = generate_history(start=start, end=end, seed=5, incidents=False)
    assert np.allclose(first["vehicle_count"], second["vehicle_count"])
    day, journal = generate_history(days=1, seed=2, incidents=True, start=start)
    assert int(day["incident_accident"].sum()) > 0
    assert any(item["type"] == "accident" for item in journal)
    assert len(day["zone"].unique()) == 10
