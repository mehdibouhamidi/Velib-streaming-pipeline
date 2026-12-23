"""Entrées/sorties Kafka : configuration du consumer, décodage validé, dead letter queue."""

from __future__ import annotations

import logging
import time
from dataclasses import dataclass
from datetime import UTC, datetime
from typing import TypeVar

from confluent_kafka import KafkaException, Message, Producer
from confluent_kafka.admin import AdminClient
from pydantic import BaseModel, ValidationError

SUPPORTED_SCHEMA_VERSIONS = {b"1"}

M = TypeVar("M", bound=BaseModel)


def consumer_config(bootstrap: str, group_id: str, client_id: str) -> dict:
    return {
        "bootstrap.servers": bootstrap,
        "group.id": group_id,
        "client.id": client_id,
        # At-least-once : on commite NOUS-MÊMES les offsets, après l'écriture en base.
        "enable.auto.commit": False,
        # Nouveau groupe : on lit tout l'historique disponible (7 jours de statuts).
        "auto.offset.reset": "earliest",
        # Délai max entre deux poll() avant d'être exclu du groupe ; pendant une panne de
        # PostgreSQL on continue à appeler poll() (partitions en pause) pour rester membre.
        "max.poll.interval.ms": 300_000,
        "session.timeout.ms": 45_000,
        "log.connection.close": False,
    }


def wait_for_kafka(bootstrap: str, topics: list[str], log, timeout_s: float = 300, interval_s: float = 3) -> None:
    """Bloque jusqu'à ce que le broker réponde et que les topics (créés par kafka-init) existent."""
    admin = AdminClient({"bootstrap.servers": bootstrap})
    deadline = time.monotonic() + timeout_s
    while True:
        try:
            md = admin.list_topics(timeout=5)
            missing = sorted(set(topics) - set(md.topics))
            if not missing:
                log.info("kafka_ready", bootstrap=bootstrap, topics=topics)
                return
            reason = f"topics absents: {missing}"
        except KafkaException as exc:
            reason = str(exc)
        if time.monotonic() > deadline:
            raise RuntimeError(f"Kafka indisponible après {timeout_s}s ({reason})")
        log.info("kafka_waiting", bootstrap=bootstrap, reason=reason)
        time.sleep(interval_s)


# ---------------------------------------------------------------------------
# Décodage + validation
# ---------------------------------------------------------------------------
@dataclass(frozen=True)
class Rejected:
    reason: str  # code stable, filtrable : json_invalid, schema_invalid, key_mismatch...
    error: str  # détail lisible


def _summarize(exc: ValidationError, limit: int = 5) -> str:
    parts = []
    for err in exc.errors()[:limit]:
        loc = ".".join(str(x) for x in err["loc"]) or "<racine>"
        parts.append(f"{loc}: {err['msg']}")
    return "; ".join(parts)


def decode(
    model: type[M], value: bytes | None, key: bytes | None, headers: list[tuple[str, bytes]] | None = None
) -> M | Rejected:
    """Valide un message. Retourne le modèle, ou la raison du rejet (jamais d'exception)."""
    version = dict(headers or []).get("schema_version")
    if version is not None and version not in SUPPORTED_SCHEMA_VERSIONS:
        return Rejected("unsupported_schema_version", f"schema_version={version!r}")
    if value is None:
        return Rejected("tombstone", "message sans valeur")
    try:
        obj = model.model_validate_json(value)
    except ValidationError as exc:
        reason = "json_invalid" if any(e["type"] == "json_invalid" for e in exc.errors()) else "schema_invalid"
        return Rejected(reason, _summarize(exc))
    expected = obj.key  # type: ignore[attr-defined]
    actual = key.decode(errors="replace") if key is not None else None
    if actual != expected:
        # La clé détermine la partition, donc l'ordre : une clé fausse casserait l'ordre par station
        return Rejected("key_mismatch", f"clé {actual!r}, attendue {expected!r}")
    return obj


def message_time(msg: Message) -> datetime:
    """Horodatage Kafka du message (heure de production), à défaut l'heure courante."""
    ts_type, ts_ms = msg.timestamp()
    if ts_type == 0 or ts_ms is None or ts_ms <= 0:  # TIMESTAMP_NOT_AVAILABLE
        return datetime.now(UTC)
    return datetime.fromtimestamp(ts_ms / 1000, UTC)


# ---------------------------------------------------------------------------
# Dead letter queue
# ---------------------------------------------------------------------------
class DeadLetterError(RuntimeError):
    """La DLQ n'a pas confirmé l'écriture : le lot ne doit pas être commité."""


class DeadLetterPublisher:
    """Republie le message d'origine (clé, valeur, headers intacts) + des headers de diagnostic.

    Le message est conservé à l'identique : une fois le bug corrigé, on peut le réinjecter
    dans son topic d'origine.
    """

    def __init__(self, bootstrap: str, topic: str, group_id: str, log) -> None:
        self._topic = topic
        self._group_id = group_id
        self._log = log
        self._producer = Producer(
            {
                "bootstrap.servers": bootstrap,
                "client.id": f"{group_id}-dlq",
                "acks": "all",
                "enable.idempotence": True,
                "linger.ms": 20,
                "log.connection.close": False,
            },
            logger=logging.getLogger("librdkafka"),
        )

    @staticmethod
    def diagnostic_headers(msg: Message, rejected: Rejected, group_id: str) -> list[tuple[str, bytes]]:
        return [
            ("dlq_reason", rejected.reason.encode()),
            ("dlq_error", rejected.error[:1000].encode()),
            ("dlq_source_topic", msg.topic().encode()),
            ("dlq_source_partition", str(msg.partition()).encode()),
            ("dlq_source_offset", str(msg.offset()).encode()),
            ("dlq_consumer_group", group_id.encode()),
            ("dlq_failed_at", datetime.now(UTC).isoformat().encode()),
        ]

    def publish(self, items: list[tuple[Message, Rejected]], timeout_s: float = 30) -> None:
        if not items:
            return
        errors: list[str] = []

        def _cb(err, _msg) -> None:
            if err is not None:
                errors.append(str(err))

        for msg, rejected in items:
            headers = list(msg.headers() or []) + self.diagnostic_headers(msg, rejected, self._group_id)
            while True:
                try:
                    self._producer.produce(
                        self._topic, key=msg.key(), value=msg.value(), headers=headers, on_delivery=_cb
                    )
                    break
                except BufferError:
                    self._producer.poll(0.5)
        remaining = self._producer.flush(timeout_s)
        if remaining or errors:
            raise DeadLetterError(f"DLQ: {remaining} en attente, erreurs: {errors[:3]}")
        for msg, rejected in items:
            self._log.warning(
                "message_dead_lettered",
                reason=rejected.reason,
                error=rejected.error[:300],
                topic=msg.topic(),
                partition=msg.partition(),
                offset=msg.offset(),
            )

    def close(self) -> None:
        self._producer.flush(10)
