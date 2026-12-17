"""A2.8: the closed reason lists equal the LLD tables, and every reason is exercised."""

from __future__ import annotations

import re
from pathlib import Path

import pytest

from ingestion.domain.reasons import (
    EXEMPT_FROM_LIVENESS,
    REGISTRY,
    HoldReason,
    QuarantineReason,
    classify,
    hold,
)

LLD = (Path(__file__).resolve().parents[2] / "docs/lld/llm-ingestion-lld.md").read_text()


def _section(title: str) -> list[list[str]]:
    body = LLD.split(title, 1)[1].split("\n### ", 1)[0].split("\n## ", 1)[0]
    rows = [r for r in body.splitlines() if r.startswith("| `") or r.startswith("| ")]
    return [[c.strip() for c in r.strip("|").split("|")] for r in rows[1:] if "---" not in r]


def _ticks(cell: str) -> set[str]:
    return set(re.findall(r"`([a-z0-9_]+)`", cell))


def test_the_quarantine_registry_equals_the_lld_table() -> None:
    rows = [r for r in _section("### 22.2 Quarantine reasons") if r[0].startswith("`")]
    lld = {_ticks(r[0]).pop(): r for r in rows}
    assert set(lld) == {r.value for r in QuarantineReason} == {r.value for r in REGISTRY}
    for reason, row in lld.items():
        e = REGISTRY[QuarantineReason(reason)]
        assert e.stages == (set() if "any" in row[1] else {x.strip() for x in row[1].split(",")})
        # a cause is a snake_case word; the long cell also names statuses (`200`) and values
        causes = {c for c in _ticks(row[2]) if not c.isdigit()}
        if reason == "collection_contract_violation":
            causes -= {"active", "provisioning"}
        assert e.causes == causes, reason
        assert e.classes == {x.strip() for x in re.findall(r"[DCP]", row[3])}
        rem = {
            x.strip()
            for x in row[4].split(",")
            if x.strip() and not x.strip().startswith("none") and x.strip() != "per cause"
        }
        assert e.remediations == rem, reason


def test_the_hold_list_equals_the_lld_table_with_its_exemptions() -> None:
    rows = [r for r in _section("### 22.3 Hold reasons (closed list)") if r[0].startswith("`")]
    lld_exempt: set[str] = set()
    names: set[str] = set()
    for r in rows:
        ns = _ticks(r[0])
        names |= ns
        if r[1].startswith("yes"):
            lld_exempt |= ns
    assert names == {h.value for h in HoldReason}
    assert {h.value for h in EXEMPT_FROM_LIVENESS} == lld_exempt


@pytest.mark.parametrize("reason", list(QuarantineReason))
def test_every_registered_triple_classifies_to_itself(reason: QuarantineReason) -> None:
    e = REGISTRY[reason]
    stage = sorted(e.stages)[0] if e.stages else "parse"
    for cause in sorted(e.causes) or [None]:
        c = classify(reason.value, stage, cause)
        assert (c.reason, c.stage, c.cause) == (reason, stage, cause)
        assert c.alert is (cause in ("infected", "unclassified"))


@pytest.mark.parametrize(
    ("reason", "stage", "cause"),
    [
        ("made_up", "parse", None),  # unknown reason
        ("size_exceeded", "store", "over_limit"),  # stage not allowed
        ("size_exceeded", "intake", "nonsense"),  # cause not allowed
        ("size_exceeded", "intake", None),  # a named cause is required
        ("out_of_taxonomy", "intake", "x"),  # takes no cause
    ],
)
def test_an_unknown_triple_becomes_unclassified_and_alerts(
    reason: str, stage: str, cause: str | None
) -> None:
    c = classify(reason, stage, cause)
    assert (c.reason, c.cause, c.alert) == (QuarantineReason.STAGE_FAILURE, "unclassified", True)


def test_a_hold_outside_the_list_is_unclassified() -> None:
    assert hold("collection_frozen") is HoldReason.COLLECTION_FROZEN
    assert hold("invented") is HoldReason.UNCLASSIFIED
