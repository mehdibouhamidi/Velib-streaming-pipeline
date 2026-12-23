"""Insertion idempotente dans PostgreSQL : rejouer des messages ne crée ni doublon ni régression.

Nécessite PostgreSQL : TEST_DATABASE_URL (ex. postgresql://velib:change_me@localhost:5432/velib).
Chaque session crée un schéma temporaire, y applique sql/*.sql, puis le supprime : les tests
ne touchent jamais aux données de la stack. Sans TEST_DATABASE_URL, ces tests sont ignorés.
"""

from __future__ import annotations

import json
import os
import uuid
from datetime import UTC, datetime, timedelta
from pathlib import Path

import pytest

psycopg = pytest.importorskip("psycopg")

from velib_consumer import db  # noqa: E402
from velib_consumer.handlers import AlertsHandler, StorageHandler  # noqa: E402
from velib_consumer.models import StationInfo, StationStatus  # noqa: E402

pytestmark = pytest.mark.db

SQL_DIR = Path(__file__).parents[1] / "sql"
NOW = datetime.now(UTC).replace(microsecond=0)


@pytest.fixture(scope="session")
def schema():
    url = os.environ.get("TEST_DATABASE_URL")
    if not url:
        pytest.skip("TEST_DATABASE_URL non défini")
    name = f"test_{uuid.uuid4().hex[:8]}"
    with psycopg.connect(url, autocommit=True) as conn:
        conn.execute(f"CREATE SCHEMA {name}")
        conn.execute(f"SET search_path TO {name}")
        for script in sorted(SQL_DIR.glob("*.sql")):
            conn.execute(script.read_text(encoding="utf-8"))
    yield url, name
    with psycopg.connect(url, autocommit=True) as conn:
        conn.execute(f"DROP SCHEMA {name} CASCADE")


@pytest.fixture
def conn(schema):
    """Connexion dans le schéma de test ; chaque test repart de tables vides."""
    url, name = schema
    with psycopg.connect(url, autocommit=True, options=f"-c search_path={name}") as c:
        c.execute(
            "TRUNCATE stations, station_status_history, station_status_current, "
            "station_alerts, station_alert_state, network_snapshots"
        )
        yield c


def st(station_id="1", minutes=0, bikes=5, docks=10, **kw) -> StationStatus:
    return StationStatus(
        city="paris",
        station_id=station_id,
        observed_at=NOW - timedelta(minutes=60 - minutes),
        num_bikes_available=bikes,
        num_docks_available=docks,
        **kw,
    )


def info(station_id="1", name="Station") -> StationInfo:
    return StationInfo(city="paris", station_id=station_id, name=name, lat=48.85, lon=2.35, capacity=20)


def count(conn, table: str) -> int:
    return conn.execute(f"SELECT count(*) FROM {table}").fetchone()[0]


# ---------------------------------------------------------------------------- historique + état courant
def test_replaying_statuses_inserts_nothing_new(conn):
    batch = [st("1", 0), st("1", 1, bikes=4), st("2", 0)]
    with conn.transaction():
        first = db.write_statuses(conn, batch)
    with conn.transaction():
        replay = db.write_statuses(conn, batch)  # at-least-once : même lot relu après un crash
    assert first["history_inserted"] == 3
    assert replay == {"history_inserted": 0, "history_duplicates": 3, "current_updated": 0}
    assert count(conn, "station_status_history") == 3


def test_current_state_never_goes_back_in_time(conn):
    db.write_statuses(conn, [st("1", 10, bikes=7)])
    result = db.write_statuses(conn, [st("1", 5, bikes=1)])  # message en retard
    assert result["current_updated"] == 0
    bikes = conn.execute("SELECT num_bikes_available FROM station_status_current").fetchone()[0]
    assert bikes == 7
    assert count(conn, "station_status_history") == 2  # l'historique garde quand même l'événement


def test_batch_with_several_states_of_a_station_keeps_the_latest(conn):
    db.write_statuses(conn, [st("1", 3, bikes=3), st("1", 9, bikes=9), st("1", 6, bikes=6)])
    assert conn.execute("SELECT num_bikes_available FROM station_status_current").fetchone()[0] == 9


def test_station_upsert_ignores_older_versions(conn):
    t = NOW
    db.upsert_stations(conn, [(info(name="Nouveau nom"), t)])
    updated = db.upsert_stations(conn, [(info(name="Ancien nom"), t - timedelta(days=1))])
    assert updated == 0
    assert conn.execute("SELECT name FROM stations").fetchone()[0] == "Nouveau nom"


def test_failed_batch_is_rolled_back_entirely(conn):
    """Une transaction par lot : si une écriture échoue, rien du lot n'est conservé."""
    with pytest.raises(psycopg.errors.CheckViolation):
        with conn.transaction():
            db.write_statuses(conn, [st("1", 0)])
            conn.execute(
                "INSERT INTO station_status_history (city, station_id, observed_at, num_bikes_available, "
                "num_docks_available) VALUES ('paris', 'x', now(), -1, 0)"
            )
    assert count(conn, "station_status_history") == 0


# ---------------------------------------------------------------------------- handlers (chemin réel des consumers)
class FakeMessage:
    """Imite confluent_kafka.Message pour rejouer un lot dans les handlers."""

    def __init__(self, topic: str, payload: dict, offset: int):
        self._topic, self._offset = topic, offset
        self._value = json.dumps(payload, default=str).encode()
        self._key = f"{payload['city']}:{payload['station_id']}".encode()

    def topic(self):
        return self._topic

    def partition(self):
        return 0

    def offset(self):
        return self._offset

    def key(self):
        return self._key

    def value(self):
        return self._value

    def headers(self):
        return [("schema_version", b"1")]

    def timestamp(self):
        return (1, int(NOW.timestamp() * 1000))


def status_payload(station_id: str, minutes: int, bikes: int, docks: int) -> dict:
    observed = NOW - timedelta(minutes=60 - minutes)
    return {
        "city": "paris",
        "station_id": station_id,
        "observed_at": int(observed.timestamp()),
        "num_bikes_available": bikes,
        "num_docks_available": docks,
    }


def test_storage_handler_replay_is_idempotent(conn):
    msgs = [FakeMessage("stations", info(str(i)).model_dump(), i) for i in range(3)]
    msgs += [FakeMessage("station_status", status_payload(str(i), 0, 5, 5), 10 + i) for i in range(3)]
    msgs.append(FakeMessage("station_status", {"city": "paris", "station_id": "9", "observed_at": "x"}, 99))
    handler = StorageHandler("stations", "station_status")

    with conn.transaction():
        first = handler.handle(conn, msgs)
    with conn.transaction():
        replay = handler.handle(conn, msgs)

    assert first.stats["history_inserted"] == 3 and first.stats["snapshots_recorded"] == 1
    assert [r.reason for _, r in first.rejected] == ["schema_invalid"]  # destiné à la DLQ
    assert replay.stats["history_inserted"] == 0 and replay.stats["history_duplicates"] == 3
    assert replay.stats["stations_upserted"] == 0 and replay.stats["snapshots_recorded"] == 0
    assert count(conn, "network_snapshots") == 1


def test_alerts_handler_replay_creates_no_duplicate_alert(conn):
    events = [(0, 5, 5), (1, 0, 10), (2, 3, 7), (3, 10, 0)]  # ok -> vide -> dispo -> pleine
    msgs = [FakeMessage("station_status", status_payload("1", m, b, d), i) for i, (m, b, d) in enumerate(events)]
    handler = AlertsHandler("station_status")

    with conn.transaction():
        first = handler.handle(conn, msgs)
    with conn.transaction():
        replay = handler.handle(conn, msgs)

    assert first.stats["alerts_inserted"] == 3 and first.stats["first_seen"] == 1
    assert replay.stats["alerts_inserted"] == 0 and replay.stats["ignored_old"] == 4
    types = [r[0] for r in conn.execute("SELECT alert_type FROM station_alerts ORDER BY observed_at")]
    assert types == ["empty", "available", "full"]


def test_network_snapshot_waits_for_a_complete_state(conn):
    db.upsert_stations(conn, [(info(str(i)), NOW) for i in range(10)])
    db.write_statuses(conn, [st(str(i), 0) for i in range(5)])  # 5/10 stations connues
    assert db.record_network_snapshot(conn) == 0
    db.write_statuses(conn, [st(str(i), 0) for i in range(5, 10)])
    assert db.record_network_snapshot(conn) == 1
    assert db.record_network_snapshot(conn) == 0  # même instantané : pas de doublon
