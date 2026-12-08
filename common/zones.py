"""Chargement des 10 secteurs du Grand Tunis."""

from __future__ import annotations

import json
from functools import lru_cache
from pathlib import Path

ZONES_PATH = Path(__file__).with_name("zones.json")

ROADS = [
    ("tunis_centre", "lac_1"),
    ("lac_1", "lac_2"),
    ("lac_2", "la_marsa"),
    ("la_marsa", "carthage"),
    ("carthage", "lac_2"),
    ("tunis_centre", "ariana"),
    ("ariana", "manouba"),
    ("tunis_centre", "megrine"),
    ("megrine", "ben_arous"),
    ("ben_arous", "rades"),
    ("megrine", "rades"),
]


@lru_cache(maxsize=1)
def load_zones(path: str | None = None) -> list[dict]:
    source = Path(path) if path else ZONES_PATH
    zones = json.loads(source.read_text(encoding="utf-8"))
    for index, zone in enumerate(zones):
        zone["index"] = index
    return zones


def zone_by_name(name: str, zones: list[dict] | None = None) -> dict | None:
    zones = zones if zones is not None else load_zones()
    for zone in zones:
        if zone["name"] == name or zone["id"] == name:
            return zone
    return None
