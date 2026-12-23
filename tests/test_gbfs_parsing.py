"""Parsing GBFS : découverte des flux, normalisation des stations, formats de types de vélos."""

from __future__ import annotations

from datetime import UTC, datetime

import pytest
from conftest import load

from velib_producer.gbfs import (
    GbfsError,
    feed_timestamp,
    message_key,
    parse_discovery,
    parse_station_information,
    parse_station_status,
    split_bike_types,
)


# ---------------------------------------------------------------------------- découverte
def test_discovery_gbfs_v2_paris():
    feeds = parse_discovery(load("paris_gbfs.json"), language="fr")
    assert feeds["station_status"].endswith("/station_status.json")
    assert feeds["station_information"].endswith("/station_information.json")


def test_discovery_gbfs_v3_lyon():
    feeds = parse_discovery(load("lyon_gbfs.json"))
    assert {"station_status", "station_information", "vehicle_types"} <= feeds.keys()


def test_discovery_prefers_requested_language():
    doc = {
        "data": {
            "en": {
                "feeds": [{"name": "station_status", "url": "en/ss"}, {"name": "station_information", "url": "en/si"}]
            },
            "fr": {
                "feeds": [{"name": "station_status", "url": "fr/ss"}, {"name": "station_information", "url": "fr/si"}]
            },
        }
    }
    assert parse_discovery(doc, language="fr")["station_status"] == "fr/ss"


def test_discovery_rejects_missing_required_feed():
    doc = {"data": {"feeds": [{"name": "station_status", "url": "x"}]}}
    with pytest.raises(GbfsError, match="station_information"):
        parse_discovery(doc)


@pytest.mark.parametrize("doc", [{}, {"data": None}, {"data": {"fr": {}}}, []])
def test_discovery_rejects_invalid_documents(doc):
    with pytest.raises(GbfsError):
        parse_discovery(doc)


# ---------------------------------------------------------------------------- horodatage
def test_feed_timestamp_velib_uses_last_updated_other(paris_status):
    # Vélib' publie lastUpdatedOther au lieu du champ standard last_updated
    assert "last_updated" not in paris_status
    assert feed_timestamp(paris_status) == paris_status["lastUpdatedOther"]


def test_feed_timestamp_gbfs_v3_rfc3339(lyon_status):
    expected = int(datetime.fromisoformat(lyon_status["last_updated"]).timestamp())
    assert feed_timestamp(lyon_status) == expected


# ---------------------------------------------------------------------------- station_information
def test_station_information_paris(paris_info):
    stations, skipped = parse_station_information(paris_info, city="paris")
    assert skipped == 0
    first = stations[0]
    assert first == {
        "city": "paris",
        "station_id": "213688169",  # entier chez Vélib' -> texte, comme le veut le standard
        "station_code": "16107",
        "name": "Benjamin Godard - Victor Hugo",
        "lat": 48.865983,
        "lon": 2.275725,
        "capacity": 35,
        "rental_methods": [],
    }


def test_station_information_lyon_localized_names(lyon_info):
    stations, _ = parse_station_information(lyon_info, city="lyon", language="fr")
    by_id = {s["station_id"]: s for s in stations}
    assert by_id["1024"]["name"] == "ROUVILLE"  # [{text, language}] -> texte
    assert by_id["2"]["name"] == ""  # nom vide réel : c'est le consumer qui le rejettera


def test_station_without_id_is_skipped():
    doc = {"data": {"stations": [{"name": "sans id"}, {"station_id": "", "name": "id vide"}, {"station_id": 7}]}}
    stations, skipped = parse_station_information(doc, city="paris")
    assert skipped == 2
    assert [s["station_id"] for s in stations] == ["7"]


# ---------------------------------------------------------------------------- station_status
def test_station_status_paris(paris_status):
    records, skipped = parse_station_status(paris_status, city="paris")
    assert skipped == 0 and len(records) == 4
    raw = paris_status["data"]["stations"][0]
    rec = records[0]
    assert rec["station_id"] == "213688169"
    # L'heure de l'événement est l'horodatage de l'instantané, pas last_reported
    assert rec["observed_at"] == paris_status["lastUpdatedOther"]
    assert rec["last_reported"] == raw["last_reported"]
    assert rec["num_bikes_available"] == raw["num_bikes_available"]
    assert rec["num_docks_available"] == raw["num_docks_available"]
    assert rec["is_installed"] is True and rec["is_renting"] is True  # 1 -> True
    # Format Vélib' [{"mechanical": n}, {"ebike": m}] : la somme doit retomber sur le total
    for rec in records:
        assert rec["num_bikes_mechanical"] + rec["num_bikes_ebike"] == rec["num_bikes_available"]


def test_station_status_lyon_gbfs_v3(lyon_status, lyon_type_map):
    records, _ = parse_station_status(lyon_status, city="lyon", type_map=lyon_type_map)
    rec = next(r for r in records if r["station_id"] == "1024")
    assert rec["num_bikes_available"] == 9  # num_vehicles_available en GBFS 3
    assert (rec["num_bikes_mechanical"], rec["num_bikes_ebike"]) == (6, 3)
    assert rec["last_reported"] == int(datetime(2026, 12, 23, 8, 34, 38, tzinfo=UTC).timestamp())
    assert rec["is_installed"] is True


def test_station_status_falls_back_to_collection_time():
    doc = {"data": {"stations": [{"station_id": "a", "num_bikes_available": 1, "num_docks_available": 2}]}}
    records, _ = parse_station_status(doc, city="paris", now=1_700_000_000)
    assert records[0]["observed_at"] == 1_700_000_000


def test_vehicle_types_map(lyon_type_map):
    # propulsion human -> mécanique, electric_assist -> électrique
    assert lyon_type_map == {"mechanical": "mechanical", "electrical": "ebike"}


# ---------------------------------------------------------------------------- types de vélos
@pytest.mark.parametrize(
    ("raw", "type_map", "expected"),
    [
        ({"mechanical": 4, "ebike": 7}, None, (4, 7)),  # standard GBFS 1.x/2.x
        ([{"mechanical": 4}, {"ebike": 7}], None, (4, 7)),  # Vélib'
        (
            [{"vehicle_type_id": "m", "count": 4}, {"vehicle_type_id": "e", "count": 7}],
            {"m": "mechanical", "e": "ebike"},
            (4, 7),
        ),  # GBFS 3 + vehicle_types
        ([{"vehicle_type_id": "electrical", "count": 2}], None, (None, 2)),  # résolu par le nom
        (None, None, (None, None)),
        ([], None, (None, None)),
        ({"mechanical": True}, None, (None, None)),  # booléen ≠ compteur
    ],
)
def test_split_bike_types(raw, type_map, expected):
    assert split_bike_types(raw, type_map) == expected


def test_message_key():
    assert message_key("paris", "213688169") == "paris:213688169"
