"""The document state machine (LLD 6.1 to 6.3). Pure rules, standard library only.

Every move is a compare-and-set (TRG-2): the write names the state it expects, so a repeat or a
race changes nothing (ST-5). The table below is S-02 to S-09; S-01 (a new row in ``received``) and
E-1 (rows deleted by an erase) are not moves between two states and are handled by the repository.
"""

from __future__ import annotations

from enum import StrEnum


class State(StrEnum):
    """``ingestion.version_state`` (LLD 4.2)."""

    RECEIVED = "received"
    PARSING = "parsing"
    INDEXED = "indexed"
    QUARANTINED = "quarantined"
    SUPERSEDED = "superseded"
    PURGED = "purged"


S = State
TRANSITIONS: dict[tuple[State, State], str] = {
    (S.RECEIVED, S.PARSING): "S-02",
    (S.RECEIVED, S.QUARANTINED): "S-03",
    (S.PARSING, S.INDEXED): "S-04",
    (S.PARSING, S.QUARANTINED): "S-05",
    (S.QUARANTINED, S.PARSING): "S-06",
    (S.RECEIVED, S.SUPERSEDED): "S-07",
    (S.PARSING, S.SUPERSEDED): "S-07",
    (S.INDEXED, S.SUPERSEDED): "S-07",
    (S.QUARANTINED, S.SUPERSEDED): "S-07",
    (S.SUPERSEDED, S.INDEXED): "S-09",
    (S.RECEIVED, S.PURGED): "S-08",
    (S.PARSING, S.PURGED): "S-08",
    (S.INDEXED, S.PURGED): "S-08",
    (S.QUARANTINED, S.PURGED): "S-08",
    (S.SUPERSEDED, S.PURGED): "S-08",
}
"""Legal moves and their ids (the diagram of LLD 6.1). Anything not here is refused."""

EVENT_ON_MOVE: dict[str, str | None] = {
    "S-03": "DocumentQuarantined",
    "S-05": "DocumentQuarantined",
}
"""Events written in the same transaction as the move (LLD 6.2). Other moves emit none here:
S-04's event follows the visibility step (LLD 7.7 step 11) and S-08's is per collection (11.3)."""

PLACEMENT_EVENT = "DocumentReceived"
"""P-1: placement stored once after C-I1 answered; not a state change."""


class IllegalTransition(ValueError):
    """A move the state machine does not allow (ST-3)."""


def transition_id(frm: State, to: State) -> str:
    """The id (S-02 to S-09) of the move ``frm`` to ``to``; raises when it is not legal."""
    try:
        return TRANSITIONS[(frm, to)]
    except KeyError:
        raise IllegalTransition(f"{frm.value} -> {to.value} is not a legal move") from None


def is_legal(frm: State, to: State) -> bool:
    """Whether ``frm`` to ``to`` is a legal move."""
    return (frm, to) in TRANSITIONS


def is_terminal(state: State) -> bool:
    """``purged`` is terminal: no move out of it (ST-3)."""
    return state is State.PURGED


def event_for(frm: State, to: State) -> str | None:
    """The event the move writes in its own transaction, if any (INT-1, ST-5)."""
    return EVENT_ON_MOVE.get(transition_id(frm, to))
