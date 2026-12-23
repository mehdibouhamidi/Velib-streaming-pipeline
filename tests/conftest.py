"""Fixtures partagées : extraits de VRAIES réponses GBFS (Paris v1/v2, Lyon v3) réduits à
quelques stations, pour tester le parsing sur les formats réels et leurs écarts au standard."""

from __future__ import annotations

import json
from pathlib import Path

import pytest

FIXTURES = Path(__file__).parent / "fixtures"


def load(name: str) -> dict:
    return json.loads((FIXTURES / name).read_text(encoding="utf-8"))


@pytest.fixture
def paris_status() -> dict:
    return load("paris_station_status.json")


@pytest.fixture
def paris_info() -> dict:
    return load("paris_station_information.json")


@pytest.fixture
def lyon_status() -> dict:
    return load("lyon_station_status.json")


@pytest.fixture
def lyon_info() -> dict:
    return load("lyon_station_information.json")


@pytest.fixture
def lyon_type_map() -> dict[str, str]:
    from velib_producer.gbfs import parse_vehicle_types

    return parse_vehicle_types(load("lyon_vehicle_types.json"))
