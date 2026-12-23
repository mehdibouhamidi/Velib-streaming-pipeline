"""Battement de cœur pour le healthcheck Docker.

La boucle principale appelle `beat()` à chaque tour : la date de modification du fichier
HEARTBEAT_FILE indique la dernière itération. Le healthcheck vérifie qu'elle est récente,
ce qui détecte un process bloqué (et pas seulement un process mort), sans ouvrir de port.
Sans HEARTBEAT_FILE (exécution locale), `beat()` ne fait rien.
"""

from __future__ import annotations

import os
import sys
import time
from pathlib import Path

_last_beat = 0.0


def beat(min_interval_s: float = 5.0) -> None:
    global _last_beat
    path = os.environ.get("HEARTBEAT_FILE")
    now = time.monotonic()
    if not path or now - _last_beat < min_interval_s:
        return
    _last_beat = now
    Path(path).touch()


def check(max_age_s: float) -> int:
    """Code de sortie du healthcheck : 0 si le dernier battement date de moins de max_age_s."""
    try:
        age = time.time() - os.path.getmtime(os.environ["HEARTBEAT_FILE"])
    except (KeyError, OSError):
        return 1
    return 0 if age < max_age_s else 1


if __name__ == "__main__":
    # python -m <package>.health <max_age_s>
    sys.exit(check(float(sys.argv[1]) if len(sys.argv) > 1 else 120))
