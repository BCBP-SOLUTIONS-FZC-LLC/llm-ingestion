"""A4.5, A5.1: the visibility rule of LLD 6.4 as a pure function."""

from __future__ import annotations

import uuid

from ingestion.domain.lifecycle import State
from ingestion.domain.versions import VersionRow, plan, winner

T, DOC = uuid.uuid4(), uuid.uuid4()


def v(n: int, state: State, tomb: str | None = None, visible: bool = False) -> VersionRow:
    return VersionRow(
        uuid.uuid4(), T, uuid.uuid4(), DOC, n, state, None, None, None, 1, 1, tomb, visible
    )


def test_the_winner_is_the_highest_eligible_version() -> None:
    rows = [v(1, State.SUPERSEDED), v(2, State.INDEXED), v(3, State.PARSING)]
    assert winner(rows) is rows[1]


def test_deleted_and_purged_and_dataless_versions_are_not_eligible() -> None:
    rows = [v(1, State.INDEXED), v(2, State.INDEXED, "deleted"), v(3, State.PURGED),
            v(4, State.QUARANTINED), v(5, State.RECEIVED), v(6, State.PARSING),
            v(7, State.INDEXED, "purged")]  # fmt: skip
    assert winner(rows) is rows[0]


def test_a_restored_tombstone_is_eligible() -> None:
    rows = [v(1, State.INDEXED), v(2, State.INDEXED, "restored")]
    assert winner(rows) is rows[1]


def test_no_winner_when_nothing_qualifies() -> None:
    assert winner([v(1, State.QUARANTINED), v(2, State.INDEXED, "deleted")]) is None
    assert winner([]) is None


def test_a_first_version_is_shown_and_nothing_else_changes() -> None:
    a = v(1, State.INDEXED)
    p = plan([a])
    assert p.show is a and p.hide == () and p.to_indexed == () and p.to_superseded == ()


def test_a_successor_hides_the_predecessor_then_shows_and_supersedes_it() -> None:
    old, new = v(1, State.INDEXED, visible=True), v(2, State.INDEXED)
    p = plan([old, new])
    assert p.hide == (old,) and p.show is new and p.to_superseded == (old,) and p.to_indexed == ()


def test_deleting_the_wrong_replacement_revives_the_predecessor() -> None:
    """LLD 6.4 "why the predecessor's data is kept": v2 deleted, v1 comes back (S-09)."""
    v1, v2 = v(1, State.SUPERSEDED), v(2, State.INDEXED, "deleted", visible=True)
    p = plan([v1, v2])
    assert p.hide == (v2,) and p.show is v1 and p.to_indexed == (v1,)
    assert p.to_superseded == (), (
        "the deleted v2 stays indexed: delete changes only S-09 here (6.5)"
    )


def test_a_restore_brings_the_winner_back_and_hides_the_lower_one_again() -> None:
    v1, v2 = v(1, State.INDEXED, visible=True), v(2, State.SUPERSEDED, "restored")
    p = plan([v1, v2])
    assert p.show is v2 and p.hide == (v1,) and p.to_indexed == (v2,) and p.to_superseded == (v1,)


def test_a_visible_winner_with_nothing_to_do_plans_nothing() -> None:
    a = v(1, State.INDEXED, visible=True)
    p = plan([a])
    assert p.show is None and p.hide == () and p.to_indexed == () and p.to_superseded == ()


def test_a_late_lower_version_is_hidden_and_superseded() -> None:
    hi, lo = v(5, State.INDEXED, visible=True), v(3, State.INDEXED, visible=True)
    p = plan([hi, lo])
    assert p.hide == (lo,) and p.to_superseded == (lo,) and p.show is None


def test_a_superseded_version_without_chunks_is_never_the_winner() -> None:
    """LLD 6.4: a predecessor that never reached `indexed` can never be revived."""
    import dataclasses

    empty = dataclasses.replace(v(1, State.SUPERSEDED), has_chunks=False)
    kept = v(2, State.SUPERSEDED)
    assert winner([empty]) is None
    assert winner([empty, kept]) is kept
    assert plan([empty]).to_indexed == ()
