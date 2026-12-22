"""Publication Kafka : producer idempotent, headers de traçabilité, attente du broker."""

from __future__ import annotations

import json
import time
from collections.abc import Callable
from dataclasses import dataclass, field
from datetime import UTC, datetime

from confluent_kafka import KafkaError, KafkaException, Producer
from confluent_kafka.admin import AdminClient

from .gbfs import SCHEMA_VERSION


def producer_config(bootstrap: str, client_id: str) -> dict:
    return {
        "bootstrap.servers": bootstrap,
        "client.id": client_id,
        # Fiabilité : écriture confirmée par toutes les répliques in-sync, et pas de doublon
        # (ni de réordonnancement) si librdkafka réessaie un envoi après une erreur réseau.
        "acks": "all",
        "enable.idempotence": True,
        # Débit : regroupe les messages par lots et compresse (le JSON GBFS est très répétitif).
        "linger.ms": 50,
        "compression.type": "zstd",
        # Si Kafka est indisponible, librdkafka garde les messages en file locale et réessaie
        # pendant 5 min avant de les déclarer en échec (ils seront alors republiés au cycle suivant).
        "delivery.timeout.ms": 300_000,
        # Le broker ferme les connexions inactives : normal, inutile de le journaliser.
        "log.connection.close": False,
    }


def wait_for_kafka(bootstrap: str, topics: list[str], log, timeout_s: float = 300, interval_s: float = 3) -> None:
    """Bloque jusqu'à ce que le broker réponde ET que les topics attendus existent.

    Les topics sont créés par le service kafka-init : on ne démarre pas avant, sinon les
    publications échoueraient (auto-création désactivée côté broker).
    """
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


@dataclass
class PublishResult:
    sent: int = 0
    delivered: int = 0
    failed: int = 0
    errors: list[str] = field(default_factory=list)


class KafkaPublisher:
    def __init__(self, producer: Producer, source: str, log) -> None:
        self._producer = producer
        self._source = source
        self._log = log

    def publish(
        self,
        topic: str,
        items: list[tuple[str, dict]],
        on_delivered: Callable[[str, dict], None] | None = None,
        flush_timeout_s: float = 30,
    ) -> PublishResult:
        """Publie (clé, valeur) puis attend les accusés de réception de Kafka."""
        result = PublishResult()
        headers = [
            ("schema_version", SCHEMA_VERSION.encode()),
            ("source", self._source.encode()),
            ("ingested_at", datetime.now(UTC).isoformat().encode()),
            ("content_type", b"application/json"),
        ]

        def make_callback(key: str, record: dict):
            def _cb(err: KafkaError | None, _msg) -> None:
                if err is None:
                    result.delivered += 1
                    if on_delivered:
                        on_delivered(key, record)
                else:
                    result.failed += 1
                    if len(result.errors) < 5:
                        result.errors.append(str(err))

            return _cb

        for key, record in items:
            value = json.dumps(record, ensure_ascii=False, separators=(",", ":")).encode()
            while True:
                try:
                    self._producer.produce(
                        topic, key=key.encode(), value=value, headers=headers, on_delivery=make_callback(key, record)
                    )
                    result.sent += 1
                    break
                except BufferError:
                    # File locale pleine : on laisse librdkafka envoyer puis on réessaie.
                    self._producer.poll(0.5)
            self._producer.poll(0)  # déclenche les callbacks déjà disponibles

        remaining = self._producer.flush(flush_timeout_s)
        if remaining:
            # Messages encore en vol : ils seront livrés (ou échoueront) plus tard ; leur callback
            # mettra l'état de déduplication à jour à ce moment-là.
            self._log.warning("kafka_flush_incomplete", topic=topic, in_flight=remaining)
        return result

    def close(self, timeout_s: float = 10) -> None:
        self._producer.flush(timeout_s)
