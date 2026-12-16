"""A1.6: every legal move passes and every illegal one fails (LLD 6.1, 6.2, ST-3)."""

from __future__ import annotations

import itertools

import pytest

from ingestion.domain.lifecycle import (
    TRANSITIONS,
    IllegalTransition,
    State,
    event_for,
    is_legal,
    is_terminal,
    transition_id,
)

# The diagram of LLD 6.1, written out independently of the table under test.
DIAGRAM = {
    ("received", "parsing"), ("received", "quarantined"), ("parsing", "indexed"),
    ("parsing", "quarantined"), ("quarantined", "parsing"), ("received", "superseded"),
    ("parsing", "superseded"), ("indexed", "superseded"), ("quarantined", "superseded"),
    ("superseded", "indexed"), ("received", "purged"), ("parsing", "purged"),
    ("indexed", "purged"), ("quarantined", "purged"), ("superseded", "purged"),
}  # fmt: skip


def test_the_table_is_the_diagram() -> None:
    assert {(a.value, b.value) for a, b in TRANSITIONS} == DIAGRAM


@pytest.mark.parametrize(("frm", "to"), list(itertools.product(State, State)))
def test_every_pair_is_legal_exactly_when_the_diagram_says(frm: State, to: State) -> None:
    legal = (frm.value, to.value) in DIAGRAM
    assert is_legal(frm, to) is legal
    if legal:
        assert transition_id(frm, to).startswith("S-")
    else:
        with pytest.raises(IllegalTransition):
            transition_id(frm, to)


def test_purged_is_terminal_and_nothing_leaves_it() -> None:
    assert is_terminal(State.PURGED)
    assert not any(is_legal(State.PURGED, to) for to in State)
    assert not any(is_terminal(s) for s in State if s is not State.PURGED)


def test_indexed_never_demotes_and_a_move_to_self_is_not_a_move() -> None:
    assert not is_legal(State.INDEXED, State.PARSING)
    assert not is_legal(State.INDEXED, State.QUARANTINED)
    assert not any(is_legal(s, s) for s in State)


def test_only_the_two_quarantine_moves_write_an_event_in_their_own_transaction() -> None:
    assert event_for(State.RECEIVED, State.QUARANTINED) == "DocumentQuarantined"
    assert event_for(State.PARSING, State.QUARANTINED) == "DocumentQuarantined"
    others = [event_for(a, b) for (a, b) in TRANSITIONS if b is not State.QUARANTINED]
    assert others == [None] * len(others)


def test_every_move_id_is_one_of_the_lld_ids() -> None:
    assert set(TRANSITIONS.values()) == {
        "S-02",
        "S-03",
        "S-04",
        "S-05",
        "S-06",
        "S-07",
        "S-08",
        "S-09",
    }
