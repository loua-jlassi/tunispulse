from common.cleaning import dedup_events, valid_air, valid_traffic, valid_weather


def test_traffic_rejects_outliers_and_keeps_normal_rows():
    assert not valid_traffic(
        {"zone": "Lac 1", "ts": "t", "event_id": "1", "avg_speed_kmh": 220, "vehicle_count": 40}
    )
    assert not valid_traffic(
        {"zone": "Lac 1", "ts": "t", "event_id": "1", "avg_speed_kmh": None, "vehicle_count": 40}
    )
    assert valid_traffic(
        {"zone": "Lac 1", "ts": "t", "event_id": "1", "avg_speed_kmh": 36, "vehicle_count": 180}
    )


def test_air_and_weather_ranges():
    assert valid_air({"zone": "Ariana", "ts": "t", "pm25": 18, "pm10": 24, "no2": 12})
    assert not valid_air({"zone": "Ariana", "ts": "t", "pm25": -1, "pm10": 24, "no2": 12})
    assert valid_weather({"zone": "Ariana", "ts": "t", "temp_c": 16, "rain_mm": 0, "wind_kmh": 8})
    assert not valid_weather({"zone": "Ariana", "ts": "t", "temp_c": 16, "rain_mm": -2, "wind_kmh": 8})


def test_dedup_keeps_first_event_id():
    kept = dedup_events(
        [
            {"event_id": "a", "value": 1},
            {"event_id": "a", "value": 2},
            {"event_id": "b", "value": 3},
            {"event_id": None, "value": 4},
        ]
    )
    assert [item["value"] for item in kept] == [1, 3]
