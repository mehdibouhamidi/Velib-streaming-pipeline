"""Point d'entrée : `python -m velib_consumer` (rôle choisi par CONSUMER_ROLE=storage|alerts)."""

from __future__ import annotations

import signal
import sys
import threading

from .config import Settings
from .handlers import AlertsHandler, StorageHandler
from .kafka_io import DeadLetterPublisher
from .log import setup_logging
from .runner import BatchRunner


def main() -> None:
    settings = Settings()
    log = setup_logging(settings.log_level, service=f"consumer-{settings.consumer_role}")

    stop = threading.Event()

    def _stop(signum, _frame) -> None:
        log.info("shutdown_requested", signal=signal.Signals(signum).name)
        stop.set()

    signal.signal(signal.SIGINT, _stop)
    signal.signal(signal.SIGTERM, _stop)

    if settings.consumer_role == "storage":
        handler = StorageHandler(settings.topic_stations, settings.topic_status)
        dlq = DeadLetterPublisher(settings.kafka_bootstrap_servers, settings.topic_dead_letter, settings.group_id, log)
    else:
        handler = AlertsHandler(settings.topic_status)
        dlq = None

    try:
        BatchRunner(settings, handler, log, stop, dlq).run()
    except Exception:
        log.exception("consumer_crashed")
        sys.exit(1)


if __name__ == "__main__":
    main()
