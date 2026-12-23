"""Accès PostgreSQL : connexion avec reconnexion, écritures idempotentes.

Toutes les fonctions d'écriture s'exécutent DANS la transaction ouverte par l'appelant
(une transaction par lot Kafka) : soit tout le lot est écrit, soit rien.
"""

from __future__ import annotations

import threading
from collections.abc import Iterable
from datetime import datetime

import psycopg

from .alerts import Alert, TrackedState
from .models import StationInfo, StationStatus


def connect_with_retry(conninfo: str, log, stop: threading.Event, backoff_max_s: float = 30) -> psycopg.Connection:
    """Se connecte à PostgreSQL, en réessayant indéfiniment (backoff exponentiel plafonné).

    autocommit=True : les transactions sont ouvertes explicitement avec `conn.transaction()`,
    ce qui rend leur début et leur fin visibles dans le code.
    """
    attempt = 0
    while True:
        try:
            conn = psycopg.connect(conninfo, autocommit=True)
            log.info("db_connected", attempt=attempt)
            return conn
        except psycopg.OperationalError as exc:
            delay = min(backoff_max_s, 2**attempt)
            log.warning("db_waiting", attempt=attempt, retry_in_s=delay, error=str(exc).strip()[:200])
            attempt += 1
            if stop.wait(delay):
                raise SystemExit(0) from exc


# ---------------------------------------------------------------------------
# Référentiel
# ---------------------------------------------------------------------------
_UPSERT_STATION = """
INSERT INTO stations (city, station_id, station_code, name, lat, lon, capacity, rental_methods, source_updated_at)
VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s)
ON CONFLICT (city, station_id) DO UPDATE SET
    station_code      = EXCLUDED.station_code,
    name              = EXCLUDED.name,
    lat               = EXCLUDED.lat,
    lon               = EXCLUDED.lon,
    capacity          = EXCLUDED.capacity,
    rental_methods    = EXCLUDED.rental_methods,
    source_updated_at = EXCLUDED.source_updated_at,
    db_updated_at     = now()
-- Garde : un message plus ancien (rejeu) n'écrase jamais une version plus récente
WHERE EXCLUDED.source_updated_at > stations.source_updated_at
"""


def upsert_stations(conn: psycopg.Connection, items: Iterable[tuple[StationInfo, datetime]]) -> int:
    # Une seule version par station dans le lot : la plus récente
    latest: dict[str, tuple[StationInfo, datetime]] = {}
    for info, ts in items:
        if info.key not in latest or ts > latest[info.key][1]:
            latest[info.key] = (info, ts)
    if not latest:
        return 0
    rows = [
        (i.city, i.station_id, i.station_code, i.name, i.lat, i.lon, i.capacity, i.rental_methods, ts)
        for i, ts in latest.values()
    ]
    with conn.cursor() as cur:
        cur.executemany(_UPSERT_STATION, rows)
        return cur.rowcount


# ---------------------------------------------------------------------------
# Statuts : historique (append idempotent) + état courant (upsert gardé)
# ---------------------------------------------------------------------------
_STATUS_COLUMNS = (
    "city, station_id, observed_at, num_bikes_available, num_bikes_mechanical, num_bikes_ebike, "
    "num_docks_available, is_installed, is_renting, is_returning, last_reported"
)
_STATUS_VALUES = "%s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s"

_INSERT_HISTORY = f"""
INSERT INTO station_status_history ({_STATUS_COLUMNS}) VALUES ({_STATUS_VALUES})
ON CONFLICT (city, station_id, observed_at) DO NOTHING
"""

_UPSERT_CURRENT = f"""
INSERT INTO station_status_current ({_STATUS_COLUMNS}) VALUES ({_STATUS_VALUES})
ON CONFLICT (city, station_id) DO UPDATE SET
    observed_at          = EXCLUDED.observed_at,
    num_bikes_available  = EXCLUDED.num_bikes_available,
    num_bikes_mechanical = EXCLUDED.num_bikes_mechanical,
    num_bikes_ebike      = EXCLUDED.num_bikes_ebike,
    num_docks_available  = EXCLUDED.num_docks_available,
    is_installed         = EXCLUDED.is_installed,
    is_renting           = EXCLUDED.is_renting,
    is_returning         = EXCLUDED.is_returning,
    last_reported        = EXCLUDED.last_reported,
    db_updated_at        = now()
-- Garde : l'état courant n'avance que vers le futur (rejeu, messages en retard)
WHERE EXCLUDED.observed_at > station_status_current.observed_at
"""


def _status_row(s: StationStatus) -> tuple:
    return (
        s.city,
        s.station_id,
        s.observed_at,
        s.num_bikes_available,
        s.num_bikes_mechanical,
        s.num_bikes_ebike,
        s.num_docks_available,
        s.is_installed,
        s.is_renting,
        s.is_returning,
        s.last_reported,
    )


def write_statuses(conn: psycopg.Connection, statuses: list[StationStatus]) -> dict[str, int]:
    if not statuses:
        return {"history_inserted": 0, "history_duplicates": 0, "current_updated": 0}
    latest: dict[str, StationStatus] = {}
    for s in statuses:
        if s.key not in latest or s.observed_at > latest[s.key].observed_at:
            latest[s.key] = s
    with conn.cursor() as cur:
        cur.executemany(_INSERT_HISTORY, [_status_row(s) for s in statuses])
        inserted = cur.rowcount
        cur.executemany(_UPSERT_CURRENT, [_status_row(s) for s in latest.values()])
        current = cur.rowcount
    return {
        "history_inserted": inserted,
        # Doublons = messages déjà en base (rejeu, at-least-once) : écartés par la clé primaire
        "history_duplicates": len(statuses) - inserted,
        "current_updated": current,
    }


# ---------------------------------------------------------------------------
# Alertes
# ---------------------------------------------------------------------------
_LOAD_STATES = """
SELECT city, station_id, state, state_since, observed_at
FROM station_alert_state
WHERE (city, station_id) IN (SELECT * FROM unnest(%s::text[], %s::text[]))
FOR UPDATE
"""

_UPSERT_STATE = """
INSERT INTO station_alert_state (city, station_id, state, state_since, observed_at)
VALUES (%s, %s, %s, %s, %s)
ON CONFLICT (city, station_id) DO UPDATE SET
    state       = EXCLUDED.state,
    state_since = EXCLUDED.state_since,
    observed_at = EXCLUDED.observed_at
WHERE EXCLUDED.observed_at > station_alert_state.observed_at
"""

_INSERT_ALERT = """
INSERT INTO station_alerts (city, station_id, observed_at, alert_type, previous_state, new_state,
                            num_bikes_available, num_docks_available)
VALUES (%s, %s, %s, %s, %s, %s, %s, %s)
ON CONFLICT (city, station_id, observed_at) DO NOTHING
"""


def load_alert_states(conn: psycopg.Connection, keys: Iterable[tuple[str, str]]) -> dict[str, TrackedState]:
    keys = list(keys)
    if not keys:
        return {}
    cities, ids = [k[0] for k in keys], [k[1] for k in keys]
    with conn.cursor() as cur:
        cur.execute(_LOAD_STATES, (cities, ids))
        return {
            f"{city}:{sid}": TrackedState(state=state, since=since, observed_at=obs)
            for city, sid, state, since, obs in cur.fetchall()
        }


def save_alerts(conn: psycopg.Connection, alerts: list[Alert], states: dict[str, TrackedState]) -> int:
    with conn.cursor() as cur:
        if states:
            cur.executemany(
                _UPSERT_STATE,
                [(*key.split(":", 1), st.state, st.since, st.observed_at) for key, st in states.items()],
            )
        if not alerts:
            return 0
        cur.executemany(
            _INSERT_ALERT,
            [
                (
                    a.city,
                    a.station_id,
                    a.observed_at,
                    a.alert_type,
                    a.previous_state,
                    a.new_state,
                    a.num_bikes_available,
                    a.num_docks_available,
                )
                for a in alerts
            ],
        )
        return cur.rowcount


# ---------------------------------------------------------------------------
# Agrégats pré-calculés pour le dashboard
# ---------------------------------------------------------------------------
def record_network_snapshot(conn: psycopg.Connection) -> int:
    """Enregistre les KPI courants du réseau (une ligne par ville et par instantané)."""
    with conn.cursor() as cur:
        cur.execute("SELECT record_network_snapshot()")
        return cur.fetchone()[0]
