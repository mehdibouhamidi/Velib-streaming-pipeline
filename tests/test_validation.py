"""Validation des messages côté consumer (Pydantic) et raisons de rejet vers la DLQ."""

from __future__ import annotations

import json
import time

import pytest
from conftest import load

from velib_consumer.kafka_io import DeadLetterPublisher, Rejected, decode
from velib_consumer.models import StationInfo, StationStatus
from velib_producer.gbfs import message_key, parse_station_information, parse_station_status

NOW = int(time.time())


def status_msg(**overrides) -> dict:
    msg = {
        "city": "paris",
        "station_id": "42",
        "observed_at": NOW,
        "num_bikes_available": 5,
        "num_bikes_mechanical": 3,
        "num_bikes_ebike": 2,
        "num_docks_available": 10,
        "is_installed": True,
        "is_renting": True,
        "is_returning": True,
        "last_reported": NOW - 600,
        "feed_last_updated": NOW,
    }
    msg.update(overrides)
    return msg


def dec(model, payload, key=b"paris:42", headers=None):
    value = payload if isinstance(payload, bytes) else json.dumps(payload).encode()
    return decode(model, value, key, headers)


# ---------------------------------------------------------------------------- contrat producer -> consumer
def test_producer_output_is_valid_for_consumer(paris_status, paris_info):
    """Le format produit par le producer (sur de vraies données) passe la validation du consumer."""
    paris_status["lastUpdatedOther"] = NOW  # fixture figée dans le passé : on la date d'aujourd'hui
    records, _ = parse_station_status(paris_status, city="paris")
    for rec in records:
        out = dec(StationStatus, rec, key=message_key("paris", rec["station_id"]).encode())
        assert isinstance(out, StationStatus), out
    stations, _ = parse_station_information(paris_info, city="paris")
    for st in stations:
        assert isinstance(dec(StationInfo, st, key=message_key("paris", st["station_id"]).encode()), StationInfo)


def test_valid_status_is_decoded():
    out = dec(StationStatus, status_msg())
    assert isinstance(out, StationStatus)
    assert out.observed_at.tzinfo is not None and out.key == "paris:42"


# ---------------------------------------------------------------------------- rejets
@pytest.mark.parametrize(
    ("payload", "reason", "detail"),
    [
        (b"{pas du json", "json_invalid", "Invalid JSON"),
        (status_msg(num_bikes_available=-3), "schema_invalid", "num_bikes_available"),
        (status_msg(num_bikes_available="12"), "schema_invalid", "valid integer"),  # entiers stricts
        (status_msg(num_docks_available=True), "schema_invalid", "num_docks_available"),
        (status_msg(num_bikes_mechanical=4, num_bikes_ebike=4), "schema_invalid", "mécaniques + électriques"),
        (status_msg(observed_at=NOW + 3600), "schema_invalid", "observed_at hors bornes"),
        (status_msg(observed_at="2026-01-01T10:00:00"), "schema_invalid", "timezone"),  # date sans fuseau
        (status_msg(city="Paris!"), "schema_invalid", "city"),
        ({k: v for k, v in status_msg().items() if k != "num_docks_available"}, "schema_invalid", "Field required"),
    ],
)
def test_invalid_status_is_rejected_with_reason(payload, reason, detail):
    out = dec(StationStatus, payload)
    assert isinstance(out, Rejected)
    assert out.reason == reason
    assert detail in out.error


def test_key_must_match_content():
    # La clé détermine la partition (donc l'ordre par station) : une clé fausse est rejetée
    out = dec(StationStatus, status_msg(), key=b"paris:WRONG")
    assert isinstance(out, Rejected) and out.reason == "key_mismatch"


def test_tombstone_is_reported():
    out = decode(StationInfo, None, b"paris:42")
    assert isinstance(out, Rejected) and out.reason == "tombstone"


def test_unsupported_schema_version_is_rejected():
    out = dec(StationStatus, status_msg(), headers=[("schema_version", b"2")])
    assert isinstance(out, Rejected) and out.reason == "unsupported_schema_version"
    assert isinstance(dec(StationStatus, status_msg(), headers=[("schema_version", b"1")]), StationStatus)


def test_real_lyon_station_with_empty_name_is_rejected(lyon_info):
    """Cas réel des données Lyon : une station au nom vide."""
    stations, _ = parse_station_information(lyon_info, city="lyon", language="fr")
    bad = next(s for s in stations if s["station_id"] == "2")
    out = dec(StationInfo, bad, key=b"lyon:2")
    assert isinstance(out, Rejected) and "name" in out.error


def test_null_island_coordinates_are_rejected():
    info = {"city": "paris", "station_id": "42", "name": "X", "lat": 0, "lon": 0}
    out = dec(StationInfo, info)
    assert isinstance(out, Rejected) and "(0, 0)" in out.error


def test_integer_station_code_is_accepted_as_text():
    info = {"city": "paris", "station_id": "42", "name": "X", "lat": 48.8, "lon": 2.3, "station_code": 16107}
    out = dec(StationInfo, info)
    assert isinstance(out, StationInfo) and out.station_code == "16107"


# ---------------------------------------------------------------------------- DLQ
class FakeMessage:
    def topic(self):
        return "station_status"

    def partition(self):
        return 2

    def offset(self):
        return 2244


def test_dead_letter_headers_describe_the_failure():
    headers = dict(
        DeadLetterPublisher.diagnostic_headers(FakeMessage(), Rejected("key_mismatch", "clé fausse"), "velib-storage")
    )
    assert headers["dlq_reason"] == b"key_mismatch"
    assert headers["dlq_source_topic"] == b"station_status"
    assert headers["dlq_source_partition"] == b"2"
    assert headers["dlq_source_offset"] == b"2244"
    assert headers["dlq_consumer_group"] == b"velib-storage"
    assert "dlq_failed_at" in headers


def test_fixture_is_real_velib_data():
    # Garde-fou : les fixtures doivent rester de vraies réponses (écarts Vélib' inclus)
    doc = load("paris_station_status.json")
    assert "numBikesAvailable" in doc["data"]["stations"][0]  # doublon camelCase propre à Vélib'
