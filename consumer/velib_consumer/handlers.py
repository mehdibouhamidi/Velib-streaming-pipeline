"""Traitement d'un lot de messages, un handler par consumer group.

Chaque handler est appelé DANS une transaction PostgreSQL ouverte par le runner : il
écrit en base et retourne les messages rejetés (destinés à la dead letter queue).
"""

from __future__ import annotations

from collections import Counter
from dataclasses import dataclass, field

import psycopg
from confluent_kafka import Message

from . import db
from .alerts import detect_transitions
from .kafka_io import Rejected, decode, message_time
from .models import StationInfo, StationStatus


@dataclass
class HandlerResult:
    stats: dict[str, int] = field(default_factory=dict)
    rejected: list[tuple[Message, Rejected]] = field(default_factory=list)


class StorageHandler:
    """Groupe `storage` : référentiel (upsert), historique (append idempotent), état courant (upsert)."""

    name = "storage"

    def __init__(self, topic_stations: str, topic_status: str) -> None:
        self.topic_stations = topic_stations
        self.topic_status = topic_status

    @property
    def topics(self) -> list[str]:
        return [self.topic_stations, self.topic_status]

    def handle(self, conn: psycopg.Connection, messages: list[Message]) -> HandlerResult:
        result = HandlerResult()
        stations, statuses = [], []
        reasons: Counter[str] = Counter()

        for msg in messages:
            model = StationInfo if msg.topic() == self.topic_stations else StationStatus
            out = decode(model, msg.value(), msg.key(), msg.headers())
            if isinstance(out, Rejected):
                if out.reason == "tombstone" and msg.topic() == self.topic_stations:
                    # Marqueur de suppression d'un topic compacté : pas une erreur
                    reasons["tombstone_ignored"] += 1
                    continue
                reasons[f"rejected_{out.reason}"] += 1
                result.rejected.append((msg, out))
            elif isinstance(out, StationInfo):
                stations.append((out, message_time(msg)))
            else:
                statuses.append(out)

        result.stats = {
            "stations_upserted": db.upsert_stations(conn, stations),
            **db.write_statuses(conn, statuses),
            # Même transaction que les statuts : les KPI sont toujours cohérents avec l'état courant
            "snapshots_recorded": db.record_network_snapshot(conn) if statuses else 0,
            **reasons,
        }
        return result


class AlertsHandler:
    """Groupe `alerts` : détecte les transitions d'état (vide, pleine, hors service, disponible).

    Les messages invalides sont seulement comptés : la DLQ appartient au groupe `storage`,
    sinon chaque message invalide y serait écrit deux fois.
    """

    name = "alerts"

    def __init__(self, topic_status: str) -> None:
        self.topic_status = topic_status

    @property
    def topics(self) -> list[str]:
        return [self.topic_status]

    def handle(self, conn: psycopg.Connection, messages: list[Message]) -> HandlerResult:
        events, invalid = [], 0
        for msg in messages:
            out = decode(StationStatus, msg.value(), msg.key(), msg.headers())
            if isinstance(out, Rejected):
                invalid += 1
            else:
                events.append(out)

        # Verrouille l'état des stations du lot (FOR UPDATE). Une station = une clé = une
        # partition = un seul consumer du groupe : pas de concurrence, mais le verrou protège
        # quand même pendant un rebalancing.
        known = db.load_alert_states(conn, {(e.city, e.station_id) for e in events})
        transitions = detect_transitions(known, events)
        alerts_inserted = db.save_alerts(conn, transitions.alerts, transitions.states)

        by_type = Counter(f"alert_{a.alert_type}" for a in transitions.alerts)
        return HandlerResult(
            stats={
                "events": len(events),
                "invalid_skipped": invalid,
                "first_seen": transitions.first_seen,
                "ignored_old": transitions.ignored_old,
                "alerts_inserted": alerts_inserted,
                **by_type,
            }
        )
