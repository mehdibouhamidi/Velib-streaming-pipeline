"""Client HTTP GBFS avec retry et backoff exponentiel (« full jitter »)."""

from __future__ import annotations

import json
import random
import time
from collections.abc import Callable

import httpx

from .gbfs import GbfsError

# Erreurs transitoires : on réessaie. Les autres 4xx (404, 403…) sont définitives.
RETRYABLE_STATUS = {408, 425, 429, 500, 502, 503, 504}


class FetchError(RuntimeError):
    """Échec définitif après épuisement des tentatives (ou erreur non transitoire)."""

    def __init__(self, message: str, status_code: int | None = None) -> None:
        super().__init__(message)
        self.status_code = status_code


def backoff_delay(attempt: int, base: float, cap: float, rng: Callable[[], float] = random.random) -> float:
    """Délai avant la tentative `attempt` (0-based) : uniforme dans [0, min(cap, base·2^attempt)].

    Le jitter évite que plusieurs clients en échec réessaient tous en même temps.
    """
    return rng() * min(cap, base * (2**attempt))


class GbfsFetcher:
    def __init__(
        self,
        client: httpx.Client,
        log,
        max_retries: int = 5,
        backoff_base: float = 1.0,
        backoff_max: float = 30.0,
        sleep: Callable[[float], None] = time.sleep,
    ) -> None:
        self._client = client
        self._log = log
        self._max_retries = max_retries
        self._base = backoff_base
        self._cap = backoff_max
        self._sleep = sleep

    def get_json(self, url: str) -> dict:
        last_error: str = ""
        for attempt in range(self._max_retries + 1):
            try:
                response = self._client.get(url)
            except httpx.TransportError as exc:  # DNS, connexion refusée, timeout…
                last_error = f"{type(exc).__name__}: {exc}"
            else:
                if response.status_code == 200:
                    try:
                        doc = response.json()
                    except (json.JSONDecodeError, UnicodeDecodeError) as exc:
                        # Corps invalide : souvent une page d'erreur HTML d'un proxy → transitoire
                        last_error = f"JSON invalide: {exc}"
                    else:
                        if not isinstance(doc, dict):
                            raise GbfsError(f"{url} : la racine JSON n'est pas un objet")
                        return doc
                elif response.status_code in RETRYABLE_STATUS:
                    last_error = f"HTTP {response.status_code}"
                else:
                    raise FetchError(f"{url} : HTTP {response.status_code}", response.status_code)

            if attempt < self._max_retries:
                delay = backoff_delay(attempt, self._base, self._cap)
                self._log.warning(
                    "http_retry", url=url, attempt=attempt + 1, error=last_error, retry_in_s=round(delay, 2)
                )
                self._sleep(delay)

        raise FetchError(f"{url} : échec après {self._max_retries + 1} tentatives ({last_error})")
