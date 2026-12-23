"""Détection des transitions d'état (consumer group « alerts »), logique pure."""

from __future__ import annotations

from datetime import UTC, datetime, timedelta

import pytest

from velib_consumer.alerts import TrackedState, classify, detect_transitions
from velib_consumer.models import StationStatus

T0 = datetime(2026, 12, 23, 8, 0, tzinfo=UTC)


def ev(minute: int, bikes: int, docks: int, station_id="1", **flags) -> StationStatus:
    return StationStatus(
        city="paris",
        station_id=station_id,
        observed_at=T0 + timedelta(minutes=minute),
        num_bikes_available=bikes,
        num_docks_available=docks,
        **flags,
    )


@pytest.mark.parametrize(
    ("bikes", "docks", "flags", "state"),
    [
        (0, 10, {}, "empty"),
        (10, 0, {}, "full"),
        (4, 6, {}, "ok"),
        (4, 6, {"is_installed": False}, "offline"),
        (4, 6, {"is_renting": False, "is_returning": False}, "offline"),
        (0, 0, {}, "offline"),  # capacité nulle : ni vide ni pleine, hors service
        (4, 6, {"is_renting": False}, "ok"),  # retour encore possible
    ],
)
def test_classify(bikes, docks, flags, state):
    assert classify(ev(0, bikes, docks, **flags)) == state


def test_first_message_records_state_without_alert():
    result = detect_transitions({}, [ev(0, 0, 10)])
    assert result.alerts == [] and result.first_seen == 1
    assert result.states["paris:1"].state == "empty"


def test_transitions_produce_one_alert_each():
    known = {"paris:1": TrackedState("ok", T0, T0)}
    events = [ev(1, 0, 10), ev(2, 0, 10), ev(3, 2, 8), ev(4, 10, 0)]  # vide, toujours vide, dispo, pleine
    result = detect_transitions(known, events)
    assert [(a.previous_state, a.alert_type) for a in result.alerts] == [
        ("ok", "empty"),
        ("empty", "available"),
        ("ok", "full"),
    ]
    final = result.states["paris:1"]
    assert final.state == "full" and final.since == T0 + timedelta(minutes=4)


def test_events_are_applied_in_chronological_order():
    known = {"paris:1": TrackedState("ok", T0, T0)}
    result = detect_transitions(known, [ev(2, 3, 7), ev(1, 0, 10)])  # arrivés dans le désordre
    assert [a.alert_type for a in result.alerts] == ["empty", "available"]


def test_replay_is_idempotent():
    """Rejouer des messages déjà pris en compte ne crée aucune alerte."""
    known = {"paris:1": TrackedState("empty", T0, T0 + timedelta(minutes=5))}
    result = detect_transitions(known, [ev(3, 10, 0), ev(5, 10, 0)])
    assert result.alerts == [] and result.ignored_old == 2 and result.states == {}


def test_unchanged_state_keeps_its_start_time():
    known = {"paris:1": TrackedState("full", T0, T0)}
    result = detect_transitions(known, [ev(10, 10, 0)])
    assert result.alerts == []
    assert result.states["paris:1"] == TrackedState("full", T0, T0 + timedelta(minutes=10))
