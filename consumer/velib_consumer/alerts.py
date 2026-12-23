"""Détection des transitions d'état d'une station (logique pure, sans Kafka ni base).

On alerte sur un CHANGEMENT d'état, pas sur un état : une station vide pendant 2 h donne
une alerte « empty » à son entrée dans l'état, puis une alerte « available » à sa sortie,
et rien entre les deux.
"""

from __future__ import annotations

from collections.abc import Iterable
from dataclasses import dataclass
from datetime import datetime

from .models import StationStatus

# Même règle que la fonction SQL station_state() (sql/02_views.sql).
OFFLINE, EMPTY, FULL, OK = "offline", "empty", "full", "ok"


def classify(s: StationStatus) -> str:
    if (
        s.is_installed is False
        or (s.is_renting is False and s.is_returning is False)
        or s.num_bikes_available + s.num_docks_available == 0
    ):
        return OFFLINE
    if s.num_bikes_available == 0:
        return EMPTY
    if s.num_docks_available == 0:
        return FULL
    return OK


def alert_type(new_state: str) -> str:
    """Retour à la normale = « available » ; sinon le type est le nouvel état."""
    return "available" if new_state == OK else new_state


@dataclass(frozen=True)
class TrackedState:
    state: str
    since: datetime  # début de l'état courant
    observed_at: datetime  # dernier message pris en compte


@dataclass(frozen=True)
class Alert:
    city: str
    station_id: str
    observed_at: datetime
    alert_type: str
    previous_state: str
    new_state: str
    num_bikes_available: int
    num_docks_available: int


@dataclass
class TransitionResult:
    alerts: list[Alert]
    states: dict[str, TrackedState]  # états modifiés, à sauvegarder
    first_seen: int = 0  # stations découvertes : état initial enregistré, sans alerte
    ignored_old: int = 0  # messages déjà pris en compte (rejeu) ou en retard


def detect_transitions(known: dict[str, TrackedState], events: Iterable[StationStatus]) -> TransitionResult:
    """Applique les événements (dans l'ordre chronologique) aux états connus.

    Idempotent : un événement dont observed_at n'est pas postérieur au dernier pris en
    compte est ignoré, donc rejouer un lot ne crée aucune alerte en double.
    """
    result = TransitionResult(alerts=[], states={})
    for ev in sorted(events, key=lambda e: e.observed_at):
        current = result.states.get(ev.key) or known.get(ev.key)
        if current is not None and ev.observed_at <= current.observed_at:
            result.ignored_old += 1
            continue
        new_state = classify(ev)
        if current is None:
            # Pas d'alerte au premier message : on ne sait pas depuis quand la station est dans cet état
            result.first_seen += 1
            result.states[ev.key] = TrackedState(new_state, ev.observed_at, ev.observed_at)
        elif new_state != current.state:
            result.alerts.append(
                Alert(
                    city=ev.city,
                    station_id=ev.station_id,
                    observed_at=ev.observed_at,
                    alert_type=alert_type(new_state),
                    previous_state=current.state,
                    new_state=new_state,
                    num_bikes_available=ev.num_bikes_available,
                    num_docks_available=ev.num_docks_available,
                )
            )
            result.states[ev.key] = TrackedState(new_state, ev.observed_at, ev.observed_at)
        else:
            result.states[ev.key] = TrackedState(current.state, current.since, ev.observed_at)
    return result
