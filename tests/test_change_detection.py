"""Détection des changements (producer) et robustesse HTTP."""

from __future__ import annotations

import copy

import httpx
import pytest
import structlog

from velib_producer.dedup import ChangeDetector, fingerprint
from velib_producer.fetcher import FetchError, GbfsFetcher, backoff_delay
from velib_producer.gbfs import GbfsError, message_key


def key(record: dict) -> str:
    return message_key(record["city"], record["station_id"])


def status(station_id="1", bikes=5, docks=10, last_reported=1000, observed_at=2000) -> dict:
    return {
        "city": "paris",
        "station_id": station_id,
        "observed_at": observed_at,
        "num_bikes_available": bikes,
        "num_bikes_mechanical": bikes,
        "num_bikes_ebike": 0,
        "num_docks_available": docks,
        "is_installed": True,
        "is_renting": True,
        "is_returning": True,
        "last_reported": last_reported,
        "feed_last_updated": observed_at,
    }


def deliver_all(detector: ChangeDetector, items) -> None:
    for k, rec in items:
        detector.mark_delivered(k, rec)


# ---------------------------------------------------------------------------- ChangeDetector
def test_first_snapshot_publishes_every_station():
    d = ChangeDetector()
    records = [status("1"), status("2")]
    assert [k for k, _ in d.changed(records, key)] == ["paris:1", "paris:2"]


def test_identical_state_in_next_snapshot_is_not_republished():
    d = ChangeDetector()
    deliver_all(d, d.changed([status(observed_at=2000)], key))
    # Nouvel instantané (observed_at change) mais état identique : rien à publier
    assert d.changed([status(observed_at=2060)], key) == []


def test_change_detected_even_if_last_reported_does_not_move():
    """Constat sur les vraies données Vélib' : le nombre de vélos change sans que
    last_reported bouge. Une déduplication sur last_reported raterait ce changement."""
    d = ChangeDetector()
    deliver_all(d, d.changed([status(bikes=5, last_reported=1000)], key))
    changed = d.changed([status(bikes=4, last_reported=1000, observed_at=2060)], key)
    assert [rec["num_bikes_available"] for _, rec in changed] == [4]


def test_older_last_reported_is_ignored():
    d = ChangeDetector()
    deliver_all(d, d.changed([status(bikes=5, last_reported=1000)], key))
    assert d.changed([status(bikes=9, last_reported=900, observed_at=2060)], key) == []


def test_state_only_advances_on_delivery():
    """Si Kafka ne confirme pas la livraison, la station reste « changée » et sera
    republiée au cycle suivant : aucune perte silencieuse."""
    d = ChangeDetector()
    assert len(d.changed([status(bikes=5)], key)) == 1  # publié, livraison jamais confirmée
    assert len(d.changed([status(bikes=5, observed_at=2060)], key)) == 1  # donc republié
    assert len(d) == 0


def test_fingerprint_ignores_snapshot_metadata():
    a, b = status(observed_at=2000), status(observed_at=2060)
    assert fingerprint(a) == fingerprint(b)
    c = copy.deepcopy(a)
    c["is_renting"] = False
    assert fingerprint(a) != fingerprint(c)


def test_stale_snapshot_detection():
    d = ChangeDetector()
    assert d.is_stale_snapshot(2000) is False
    assert d.is_stale_snapshot(1990) is True  # réponse plus ancienne (autre serveur derrière le CDN)
    assert d.is_stale_snapshot(2000) is False  # même instantané : pas plus ancien
    assert d.is_stale_snapshot(None) is False


# ---------------------------------------------------------------------------- backoff
def test_backoff_is_exponential_and_capped():
    always_max = lambda: 1.0  # noqa: E731 - jitter neutralisé
    assert [backoff_delay(a, 1, 30, always_max) for a in range(7)] == [1, 2, 4, 8, 16, 30, 30]
    assert backoff_delay(3, 1, 30, lambda: 0.5) == 4  # full jitter : uniforme dans [0, plafond]


# ---------------------------------------------------------------------------- fetcher HTTP
def make_fetcher(responses: list, max_retries=3):
    calls = []

    def handler(request: httpx.Request) -> httpx.Response:
        calls.append(request.url)
        item = responses[min(len(calls) - 1, len(responses) - 1)]
        if isinstance(item, Exception):
            raise item
        return item

    sleeps: list[float] = []
    client = httpx.Client(transport=httpx.MockTransport(handler))
    fetcher = GbfsFetcher(client, structlog.get_logger(), max_retries=max_retries, sleep=sleeps.append)
    return fetcher, calls, sleeps


def test_fetcher_retries_transient_errors_then_succeeds():
    fetcher, calls, sleeps = make_fetcher(
        [
            httpx.ConnectError("DNS"),
            httpx.Response(503),
            httpx.Response(200, content=b"<html>proxy</html>"),  # JSON invalide : transitoire
            httpx.Response(200, json={"data": {}}),
        ]
    )
    assert fetcher.get_json("https://example.test/gbfs.json") == {"data": {}}
    assert len(calls) == 4 and len(sleeps) == 3


def test_fetcher_does_not_retry_client_errors():
    fetcher, calls, _ = make_fetcher([httpx.Response(404)])
    with pytest.raises(FetchError) as exc:
        fetcher.get_json("https://example.test/missing.json")
    assert exc.value.status_code == 404 and len(calls) == 1


def test_fetcher_gives_up_after_max_retries():
    fetcher, calls, _ = make_fetcher([httpx.Response(500)], max_retries=2)
    with pytest.raises(FetchError, match="3 tentatives"):
        fetcher.get_json("https://example.test/x.json")
    assert len(calls) == 3


def test_fetcher_rejects_non_object_json():
    fetcher, _, _ = make_fetcher([httpx.Response(200, json=[1, 2])])
    with pytest.raises(GbfsError):
        fetcher.get_json("https://example.test/x.json")
