from datetime import datetime, timedelta, timezone

from common.anomaly import ZoneMonitor
from common.features import feature_columns
from common.zones import load_zones


def _clock(minutes: int = 0) -> datetime:
    return datetime(2026, 12, 7, 8, 0, tzinfo=timezone.utc) + timedelta(minutes=minutes)


def test_sudden_speed_drop_is_an_accident():
    monitor = ZoneMonitor(cooldown_sec=60)
    alerts = []
    for minute in range(20):
        alerts.extend(monitor.observe(_clock(minute), 42, 200, 20, 0))
    alerts.extend(monitor.observe(_clock(20), 10, 210, 22, 0))
    assert any(item["type"] == "accident" for item in alerts)


def test_rain_slowdown_is_not_an_accident():
    monitor = ZoneMonitor(cooldown_sec=60)
    alerts = []
    for minute in range(20):
        alerts.extend(monitor.observe(_clock(minute), 40, 180, 18, 0))
    alerts.extend(monitor.observe(_clock(20), 28, 190, 16, 9))
    assert not any(item["type"] == "accident" for item in alerts)


def test_pollution_nulls_and_frozen_values():
    pollution = ZoneMonitor()
    assert any(item["type"] == "pollution" for item in pollution.observe(_clock(), 35, 120, 130, 0))

    mute = ZoneMonitor(cooldown_sec=10)
    first = mute.observe(_clock(), None, None, 15, 0)
    second = mute.observe(_clock() + timedelta(seconds=12), None, None, 15, 0)
    assert first == []
    assert any(item["type"] == "panne_capteur" for item in second)

    frozen = ZoneMonitor(cooldown_sec=10)
    frozen.observe(_clock(), 30, 100, 12, 0)
    frozen.observe(_clock(1), 30, 100, 12, 0)
    found = frozen.observe(_clock() + timedelta(seconds=80), 30, 100, 12, 0)
    assert any(item["type"] == "panne_capteur" for item in found)


def test_feature_list_has_no_incident_label():
    columns = feature_columns(load_zones())
    assert all("incident" not in column for column in columns)
    assert "profile_ahead" in columns
    assert columns.count("load") == 1
