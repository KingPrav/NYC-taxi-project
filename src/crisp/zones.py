"""Taxi zone reference data bundled with the package.

crz_zones.csv lists the 38 taxi zones inside the Congestion Relief Zone (Manhattan at
and below 60th Street), from the MTA "Central Business District Taxi Zones" dataset
(data.ny.gov, yfdc-w5jh). taxi_zone_lookup.csv is the TLC zone lookup table.
Both ship inside the package so EMR jobs need no extra files.
"""

from __future__ import annotations

import csv
import io
from functools import lru_cache
from importlib import resources
from typing import Dict, FrozenSet, Tuple


def _read_csv(name: str):
    text = resources.files("crisp").joinpath("reference").joinpath(name).read_text()
    return list(csv.DictReader(io.StringIO(text)))


@lru_cache(maxsize=None)
def crz_zone_ids() -> FrozenSet[int]:
    return frozenset(int(row["location_id"]) for row in _read_csv("crz_zones.csv"))


@lru_cache(maxsize=None)
def zone_lookup() -> Dict[int, Tuple[str, str]]:
    """LocationID -> (borough, zone name)."""
    return {int(row["LocationID"]): (row["Borough"], row["Zone"]) for row in _read_csv("taxi_zone_lookup.csv")}
