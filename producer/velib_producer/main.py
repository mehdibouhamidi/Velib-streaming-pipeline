"""Boucle principale du producer."""

from __future__ import annotations

import logging
import signal
import threading
import time

import httpx
from confluent_kafka import Producer

from . import gbfs, health
from .config import Settings
from .dedup import ChangeDetector
from .fetcher import FetchError, GbfsFetcher, backoff_delay
from .log import setup_logging
from .publisher import KafkaPublisher, producer_config, wait_for_kafka

STALE_FEED_WARNING_S = 600  # un flux "temps réel" vieux de plus de 10 min est suspect


class ProducerApp:
    def __init__(self, settings: Settings) -> None:
        self.s = settings
        self.log = setup_logging(settings.log_level).bind(city=settings.city)
        self.stop = threading.Event()
        self.detector = ChangeDetector()
        self.feeds: dict[str, str] = {}
        self.type_map: dict[str, str] = {}
        self.discovered_at = float("-inf")
        self.next_info_at = 0.0  # référentiel publié dès le premier cycle

        self.http = httpx.Client(
            timeout=settings.http_timeout_seconds,
            follow_redirects=True,
            headers={"User-Agent": "velib-streaming-pipeline/1.0 (+GBFS producer)"},
        )
        self.fetcher = GbfsFetcher(
            self.http,
            self.log,
            max_retries=settings.http_max_retries,
            backoff_base=settings.http_backoff_base_seconds,
            backoff_max=settings.http_backoff_max_seconds,
        )
        self.publisher: KafkaPublisher | None = None

    # ------------------------------------------------------------------ setup
    def _install_signal_handlers(self) -> None:
        def _handler(signum, _frame):
            self.log.info("shutdown_requested", signal=signal.Signals(signum).name)
            self.stop.set()

        signal.signal(signal.SIGINT, _handler)
        signal.signal(signal.SIGTERM, _handler)

    def discover(self, retry_forever: bool) -> bool:
        """Lit gbfs.json et met à jour la liste des flux.

        Au démarrage (retry_forever=True) on ne peut rien faire sans les URLs : on réessaie
        avec backoff jusqu'au succès ou à l'arrêt. Lors du rafraîchissement quotidien, un échec
        n'est pas bloquant : on garde les URLs connues et le flux de statuts continue.
        """
        attempt = 0
        while not self.stop.is_set():
            try:
                doc = self.fetcher.get_json(self.s.gbfs_url)
                self.feeds = gbfs.parse_discovery(doc, self.s.gbfs_language)
                self.discovered_at = time.monotonic()
                self.log.info("gbfs_discovered", url=self.s.gbfs_url, feeds=sorted(self.feeds))
                return True
            except (FetchError, gbfs.GbfsError) as exc:
                if not retry_forever:
                    self.log.warning("gbfs_rediscovery_failed", error=str(exc), keeping=sorted(self.feeds))
                    return False
                delay = backoff_delay(attempt, 5, 300)
                self.log.error("gbfs_discovery_failed", error=str(exc), retry_in_s=round(delay, 1))
                attempt += 1
                self.stop.wait(delay)
        return False

    # ------------------------------------------------------------------ cycles
    def refresh_vehicle_types(self) -> None:
        """Optionnel (GBFS ≥ 2.1) : sert à classer les vélos en mécaniques / électriques."""
        url = self.feeds.get("vehicle_types")
        if not url:
            return
        try:
            self.type_map = gbfs.parse_vehicle_types(self.fetcher.get_json(url))
            self.log.info("vehicle_types_loaded", types=self.type_map)
        except (FetchError, gbfs.GbfsError) as exc:
            self.log.warning("vehicle_types_failed", error=str(exc), keeping=self.type_map)

    def publish_station_information(self) -> None:
        self.refresh_vehicle_types()
        doc = self.fetcher.get_json(self.feeds["station_information"])
        stations, skipped = gbfs.parse_station_information(doc, self.s.city, self.s.gbfs_language)
        items = [(gbfs.message_key(r["city"], r["station_id"]), r) for r in stations]
        res = self.publisher.publish(self.s.topic_stations, items)
        self.log.info(
            "station_information_published",
            stations=len(stations),
            skipped_no_id=skipped,
            delivered=res.delivered,
            failed=res.failed,
            errors=res.errors or None,
        )
        if res.failed == 0:
            self.next_info_at = time.monotonic() + self.s.info_refresh_seconds

    def publish_station_status(self) -> None:
        started = time.monotonic()
        doc = self.fetcher.get_json(self.feeds["station_status"])
        feed_ts = gbfs.feed_timestamp(doc)
        feed_age = round(time.time() - feed_ts) if feed_ts else None
        if self.detector.is_stale_snapshot(feed_ts):
            self.log.warning("stale_snapshot_ignored", feed_ts=feed_ts, feed_age_s=feed_age)
            return

        statuses, skipped = gbfs.parse_station_status(doc, self.s.city, self.type_map, now=int(time.time()))
        changed = self.detector.changed(statuses, lambda r: gbfs.message_key(r["city"], r["station_id"]))
        res = self.publisher.publish(self.s.topic_status, changed, on_delivered=self.detector.mark_delivered)

        level = "warning" if (feed_age or 0) > STALE_FEED_WARNING_S or res.failed else "info"
        getattr(self.log, level)(
            "station_status_cycle",
            fetched=len(statuses),
            changed=len(changed),
            delivered=res.delivered,
            failed=res.failed,
            skipped_no_id=skipped,
            tracked_stations=len(self.detector),
            feed_age_s=feed_age,
            duration_ms=round((time.monotonic() - started) * 1000),
            errors=res.errors or None,
        )

    def _guarded(self, feed: str, fn) -> None:
        """Isole chaque flux : l'échec du référentiel ne bloque pas les statuts, et inversement."""
        try:
            fn()
        except FetchError as exc:
            self.log.error("fetch_failed", feed=feed, error=str(exc), status_code=exc.status_code)
            if exc.status_code == 404:  # l'opérateur a peut-être déplacé ses flux → redécouverte
                self.next_info_at = 0.0
        except gbfs.GbfsError as exc:
            self.log.error("invalid_gbfs_response", feed=feed, error=str(exc))

    def tick(self) -> None:
        if time.monotonic() >= self.next_info_at:
            if time.monotonic() - self.discovered_at > 60:  # pas de double appel au démarrage
                self.discover(retry_forever=False)  # rafraîchit la liste des flux une fois par jour
            self._guarded("station_information", self.publish_station_information)
        self._guarded("station_status", self.publish_station_status)

    # ------------------------------------------------------------------ run
    def run(self) -> None:
        self._install_signal_handlers()
        self.log.info(
            "producer_starting",
            gbfs_url=self.s.gbfs_url,
            bootstrap=self.s.kafka_bootstrap_servers,
            poll_interval_s=self.s.poll_interval_seconds,
        )
        wait_for_kafka(self.s.kafka_bootstrap_servers, [self.s.topic_stations, self.s.topic_status], self.log)
        self.publisher = KafkaPublisher(
            Producer(
                producer_config(self.s.kafka_bootstrap_servers, self.s.kafka_client_id),
                logger=logging.getLogger("librdkafka"),  # logs librdkafka → JSON comme le reste
            ),
            source=self.s.gbfs_url,
            log=self.log,
        )
        self.discover(retry_forever=True)

        # Cadence fixe : on vise start + n·interval, sans dériver de la durée de chaque cycle.
        next_tick = time.monotonic()
        while not self.stop.is_set():
            self.tick()
            health.beat(min_interval_s=0)
            next_tick += self.s.poll_interval_seconds
            if next_tick < time.monotonic():  # cycle plus long que l'intervalle : on recale
                next_tick = time.monotonic()
            self.stop.wait(max(0.0, next_tick - time.monotonic()))

        self.publisher.close()
        self.http.close()
        self.log.info("producer_stopped")


def main() -> None:
    ProducerApp(Settings()).run()
