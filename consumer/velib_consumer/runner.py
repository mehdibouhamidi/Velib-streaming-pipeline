"""Boucle de consommation par lots, garantie at-least-once.

Pour chaque lot :  transaction PostgreSQL  ->  DLQ (messages rejetés)  ->  commit des offsets.
Les offsets ne sont commités qu'une fois les données durables : un crash entre deux étapes
fait relire le lot, et l'idempotence des écritures absorbe les doublons.

Cas d'erreur :
- PostgreSQL ou DLQ indisponible : partitions mises en PAUSE, nouvelle tentative avec backoff.
  On continue d'appeler poll() pour rester membre du consumer group ; le lag monte, puis se
  résorbe au retour de la base.
- Message « poison » refusé par la base (contrainte CHECK, valeur hors type) : le lot est
  rejoué message par message, et seul le fautif part en DLQ. Sans ça, il bloquerait
  le pipeline indéfiniment.
"""

from __future__ import annotations

import logging
import threading
import time
from collections import Counter

import psycopg
from confluent_kafka import Consumer, KafkaError, KafkaException, Message, TopicPartition

from . import health
from .config import Settings
from .db import connect_with_retry
from .handlers import HandlerResult
from .kafka_io import DeadLetterError, DeadLetterPublisher, Rejected, consumer_config, wait_for_kafka

# Erreurs liées aux DONNÉES : réessayer ne servirait à rien.
POISON_ERRORS = (psycopg.DataError, psycopg.IntegrityError)


class BatchRunner:
    def __init__(self, settings: Settings, handler, log, stop: threading.Event, dlq: DeadLetterPublisher | None):
        self._s = settings
        self._handler = handler
        self._log = log
        self._stop = stop
        self._dlq = dlq
        self._conn: psycopg.Connection | None = None
        self._consumer: Consumer | None = None
        self._rebalances = 0

    # ------------------------------------------------------------------ cycle de vie
    def run(self) -> None:
        topics = list(self._handler.topics)
        wait_for_kafka(
            self._s.kafka_bootstrap_servers, topics + ([self._s.topic_dead_letter] if self._dlq else []), self._log
        )
        self._conn = connect_with_retry(self._s.conninfo(), self._log, self._stop, self._s.retry_backoff_max_seconds)
        self._consumer = Consumer(
            consumer_config(self._s.kafka_bootstrap_servers, self._s.group_id, f"{self._s.group_id}-1"),
            logger=logging.getLogger("librdkafka"),
        )
        self._consumer.subscribe(topics, on_assign=self._on_assign, on_revoke=self._on_revoke)
        self._log.info(
            "consumer_started", group_id=self._s.group_id, topics=topics, batch_size=self._s.consumer_batch_size
        )
        try:
            while not self._stop.is_set():
                health.beat()
                msgs = self._consumer.consume(self._s.consumer_batch_size, self._s.consumer_poll_timeout_seconds)
                batch = [m for m in msgs if self._keep(m)]
                if batch:
                    self._process(batch)
        finally:
            self._log.info("consumer_stopping")
            self._consumer.close()  # quitte le groupe proprement (rebalancing immédiat)
            if self._dlq:
                self._dlq.close()
            if self._conn:
                self._conn.close()

    def _keep(self, msg: Message) -> bool:
        err = msg.error()
        if err is None:
            return True
        if err.code() == KafkaError._PARTITION_EOF:
            return False
        if err.fatal():
            raise KafkaException(err)
        self._log.warning("kafka_message_error", error=str(err))
        return False

    def _on_assign(self, _consumer, partitions) -> None:
        self._rebalances += 1
        self._log.info("partitions_assigned", partitions=[f"{p.topic}[{p.partition}]" for p in partitions])

    def _on_revoke(self, _consumer, partitions) -> None:
        self._rebalances += 1
        self._log.info("partitions_revoked", partitions=[f"{p.topic}[{p.partition}]" for p in partitions])

    # ------------------------------------------------------------------ traitement d'un lot
    def _process(self, batch: list[Message]) -> None:
        generation = self._rebalances
        started = time.monotonic()
        attempt, paused, one_by_one = 0, False, False
        try:
            while True:
                if self._stop.is_set():
                    return  # rien n'est commité : le lot sera relu au redémarrage
                try:
                    result = self._write_one_by_one(batch) if one_by_one else self._write(batch)
                    break
                except POISON_ERRORS as exc:
                    self._log.error(
                        "batch_poison_detected",
                        error=str(exc).strip()[:300],
                        error_type=type(exc).__name__,
                        messages=len(batch),
                    )
                    one_by_one = True
                except (psycopg.Error, DeadLetterError) as exc:
                    attempt += 1
                    delay = min(self._s.retry_backoff_max_seconds, 2 ** min(attempt - 1, 10))
                    self._log.warning(
                        "batch_write_failed",
                        attempt=attempt,
                        retry_in_s=delay,
                        error_type=type(exc).__name__,
                        error=str(exc).strip()[:300],
                    )
                    self._drop_broken_connection()
                    if not paused:
                        self._consumer.pause(self._consumer.assignment())
                        paused = True
                    if self._wait_alive(delay, generation):
                        self._log.warning("batch_abandoned_after_rebalance", messages=len(batch))
                        return
        finally:
            if paused:
                self._consumer.resume(self._consumer.assignment())

        self._commit(batch)
        self._log.info(
            "batch_processed",
            messages=len(batch),
            attempts=attempt + 1,
            dead_lettered=len(result.rejected),
            lag=self._lag(),
            duration_ms=round((time.monotonic() - started) * 1000),
            **result.stats,
        )

    def _connection(self) -> psycopg.Connection:
        if self._conn is None or self._conn.closed or self._conn.broken:
            self._conn = psycopg.connect(self._s.conninfo(), autocommit=True)
            self._log.info("db_reconnected")
        return self._conn

    def _drop_broken_connection(self) -> None:
        if self._conn is not None and (self._conn.broken or self._conn.closed):
            self._conn.close()
            self._conn = None

    def _write(self, batch: list[Message]) -> HandlerResult:
        conn = self._connection()
        with conn.transaction():  # COMMIT si tout passe, ROLLBACK sinon
            result = self._handler.handle(conn, batch)
        self._dead_letter(result.rejected)
        return result

    def _write_one_by_one(self, batch: list[Message]) -> HandlerResult:
        conn = self._connection()
        total = HandlerResult(stats=Counter())
        for msg in batch:
            try:
                with conn.transaction():
                    r = self._handler.handle(conn, [msg])
                total.stats.update(r.stats)
                total.rejected.extend(r.rejected)
            except POISON_ERRORS as exc:
                total.rejected.append((msg, Rejected("db_rejected", f"{type(exc).__name__}: {exc}".strip())))
        self._dead_letter(total.rejected)
        total.stats = dict(total.stats)
        return total

    def _dead_letter(self, rejected: list[tuple[Message, Rejected]]) -> None:
        if not rejected:
            return
        if self._dlq is not None:
            self._dlq.publish(rejected)
            return
        for msg, rej in rejected:
            self._log.warning(
                "message_skipped",
                reason=rej.reason,
                error=rej.error[:300],
                topic=msg.topic(),
                partition=msg.partition(),
                offset=msg.offset(),
            )

    def _wait_alive(self, delay: float, generation: int) -> bool:
        """Attend `delay` secondes en appelant poll() (partitions en pause) pour rester dans le groupe.

        Retourne True si le lot doit être abandonné : arrêt demandé, ou rebalancing (les
        partitions repartent alors de leurs offsets commités, le lot sera relu).
        """
        deadline = time.monotonic() + delay
        while not self._stop.is_set():
            health.beat()  # vivant pendant une panne de la base : on attend, on n'est pas bloqué
            remaining = deadline - time.monotonic()
            if remaining <= 0:
                return False
            msg = self._consumer.poll(min(1.0, remaining))
            if msg is not None and msg.error() is None:
                # Seule une partition fraîchement assignée (donc pas en pause) peut livrer un
                # message ici : on rembobine pour le relire plus tard, et on la met en pause.
                try:
                    self._consumer.seek(TopicPartition(msg.topic(), msg.partition(), msg.offset()))
                    self._consumer.pause(self._consumer.assignment())
                except KafkaException as exc:
                    self._log.warning("seek_failed", error=str(exc))
            if self._rebalances != generation:
                return True
        return True

    def _commit(self, batch: list[Message]) -> None:
        last: dict[tuple[str, int], int] = {}
        for m in batch:
            key = (m.topic(), m.partition())
            last[key] = max(last.get(key, -1), m.offset())
        # L'offset commité est celui du PROCHAIN message à lire, d'où le +1
        offsets = [TopicPartition(t, p, o + 1) for (t, p), o in last.items()]
        try:
            self._consumer.commit(offsets=offsets, asynchronous=False)
        except KafkaException as exc:
            # Ex. rebalancing en cours : les données sont en base, le lot sera relu et
            # dédupliqué par les clés primaires. On le signale sans s'arrêter.
            self._log.warning("offset_commit_failed", error=str(exc))

    def _lag(self) -> int | None:
        """Lag total du consumer sur ses partitions : messages publiés mais pas encore lus.

        Position locale + watermarks en cache (mis à jour par les fetchs) : aucun appel réseau.
        """
        total = 0
        try:
            for tp in self._consumer.position(self._consumer.assignment()):
                if tp.offset < 0:  # position encore inconnue (partition pas encore lue)
                    continue
                _low, high = self._consumer.get_watermark_offsets(tp, cached=True)
                if high is None or high < 0:
                    return None
                total += max(0, high - tp.offset)
        except KafkaException:
            return None
        return total
