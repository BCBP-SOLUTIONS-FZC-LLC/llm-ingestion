#!/usr/bin/env python3
"""Refresh the generated block of the status section at the top of docs/build-tracker.md.

Everything between the two markers is computed: from the tracker's own rows (built, proven, waits),
from the test folders (pytest --collect-only), the migrations, the source files and the Ingestion
LLD's decision and open-question registers. Nothing is typed by hand, so nothing goes stale.
The dated readings below the markers are hand-kept and are not touched.

    python scripts/tracker_status.py          rewrite the block
    python scripts/tracker_status.py --check  exit 1 if the block is out of date (writes nothing)
"""

from __future__ import annotations

import collections
import re
import subprocess
import sys
from pathlib import Path

ROOT = Path(__file__).resolve().parent.parent
TRACKER = ROOT / "docs/build-tracker.md"
LLD = ROOT / "docs/lld/llm-ingestion-lld.md"
START, END = "<!-- status:generated:start -->", "<!-- status:generated:end -->"

SLICES = {
    "A0": "Skeleton and isolation",
    "A1": "Intake and state machine",
    "A2": "Collection, key, decrypt",
    "A3": "Parse, chunk and enrich",
    "A4": "Embed, store, first searchable document",
    "A5": "Lifecycle",
    "A6": "Erasure",
    "A7": "Scanned lane and capacity",
    "A8": "Hardening",
}

# A row can wait on more than one thing, so these counts overlap. Keyword rules, applied to the
# "Start now?" text of an unbuilt row and to the "Proven when" text of a built row.
WAITS = [
    ("Platform (S3, queue, topic, key service, cluster, GPU, release, staging)", ("Platform",)),
    ("Real documents (TL)", ("documents", "(TL)")),
    ("Legal's licence answer", ("Legal", "AGPL")),
    ("The Domain Profile Service", ("Domain Profile",)),
    ("The Gateway's OCR route", ("Gateway",)),
    ("The parked workers repository", ("workers repo", "workers repository")),
    ("R&G (the restore order and drill, OQ-48)", ("OQ-48", "restore drill")),
    ("Our own rows not built yet", (r"A\d\.\d", "not built")),
]
NEEDS = [
    (
        "Real Tender (events, handover, status)",
        ("Tender", "handover", "events", "delivery", "wrong-delete", "role event"),
    ),
    (
        "Real infrastructure (cluster, queue, key service, node, pod, staging)",
        ("cluster", "queue", "key service", "node", "pod", "staging"),
    ),
    ("Real documents", ("documents",)),
    ("Temporal or the workers repository", ("Temporal", "Workers repo")),
    ("R&G's real service or consumers", ("R&G",)),
    ("The real Gateway", ("Gateway",)),
    ("Nothing beyond CI", ("none beyond CI",)),
]


def bar(pct: float) -> str:
    """A ten-character bar for a percentage."""
    n = round(pct / 10)
    return "█" * n + "░" * (10 - n)


def pct(a: int, b: int) -> str:
    """A as a whole-number percentage of b."""
    return f"{100 * a / b:.0f}%" if b else "0%"


def rows() -> list[dict[str, object]]:
    """Every item row of the tracker: id, the two text columns and the three ticks."""
    out = []
    for line in TRACKER.read_text().split("\n"):
        if re.match(r"^\| [AB][0-9]\.\d+ \|", line):
            c = [x.strip() for x in line.strip().strip("|").split("|")]
            if len(c) == 7:
                out.append(
                    {
                        "id": c[0],
                        "proven_when": c[3],
                        "start": c[4],
                        "built": "l" in c[5] or "x" in c[5],
                        "proven": "x" in c[6],
                        "stub": "s" in c[6],
                    }
                )
    return out


def labelled(
    items: list[dict[str, object]], rules: list[tuple[str, tuple[str, ...]]], key: str, other: str
) -> list[tuple[str, list[str]]]:
    """Group rows by keyword rule over one text column; rows no rule matches go under ``other``."""
    result = []
    for label, kws in rules:
        ids = [str(r["id"]) for r in items if any(re.search(k, str(r[key])) for k in kws)]
        if ids:
            result.append((label, ids))
    covered = {i for _, ids in result for i in ids}
    rest = [str(r["id"]) for r in items if str(r["id"]) not in covered]
    if rest:
        result.append((other, rest))
    return result


def test_counts() -> tuple[int, dict[str, int]] | None:
    """Tests collected, in total and per folder of tests/; None if pytest cannot collect."""
    try:
        p = subprocess.run(  # noqa: S603
            [
                sys.executable, "-m", "pytest", "--collect-only", "-q",
                "-m", "integration or not integration", "-p", "no:cacheprovider",
            ],  # fmt: skip
            cwd=ROOT, capture_output=True, text=True, check=False, timeout=120,
        )  # fmt: skip
    except OSError, subprocess.TimeoutExpired:
        return None
    folders: collections.Counter[str] = collections.Counter()
    for line in p.stdout.split("\n"):
        if "::" in line:
            parts = line.split("::")[0].split("/")
            if len(parts) > 1:
                folders[parts[1]] += 1
    return (sum(folders.values()), dict(folders)) if folders else None


def lld_counts() -> tuple[dict[str, int], dict[str, int]]:
    """Status counts of the LLD's decision register and open-question register."""
    text = LLD.read_text().split("\n")

    def cells(line: str) -> list[str]:
        return [c.strip() for c in line.strip().strip("|").split("|")]

    dec: collections.Counter[str] = collections.Counter()
    for line in text:
        if re.match(r"^\| (ID|D)-\d+ \|", line):
            s = re.sub(r"[*`]", "", cells(line)[-1]).lower()
            dec[
                "decided or agreed"
                if re.match(r"(decided|agreed)", s)
                else "proposed"
                if s.startswith("proposed")
                else "other (superseded, deferred)"
            ] += 1
    oq: collections.Counter[str] = collections.Counter()
    for line in text:
        if re.match(r"^\| \*\*OQ-\d+\*\*", line):
            s = re.sub(r"[*`]", "", cells(line)[-1]).lower()
            oq[
                "resolved"
                if re.match(r"(closed|decided|deferred|rule decided|answered|agreed)", s)
                else "proposed"
                if s.startswith("proposed")
                else "open"
            ] += 1
    return dict(dec), dict(oq)


def block() -> str:
    """The generated markdown between the two markers."""
    allrows = rows()
    svc = [r for r in allrows if str(r["id"])[0] == "A"]
    wk = [r for r in allrows if str(r["id"])[0] == "B"]
    n = len(svc)
    built = [r for r in svc if r["built"]]
    proven = [r for r in svc if r["proven"]]
    stub = [r for r in svc if r["stub"]]
    unproven = [r for r in svc if r["built"] and not r["proven"]]
    unbuilt = [r for r in svc if not r["built"]]
    start = [r for r in svc if "Yes" in str(r["start"])]  # the tracker's own command counts "Yes"
    o: list[str] = []
    o.append(f"**Launch items, Ingestion Service (A0 to A8): {n} rows, each worth the same**\n")
    o.append("| Measure | Rows | Share |\n|---|---:|---:|")
    o.append(f"| Built | {len(built)} | {pct(len(built), n)} |")
    o.append(
        "| **Proven on the real thing (the headline)** "
        f"| **{len(proven)}** | **{pct(len(proven), n)}** |"
    )
    o.append(f"| Proven on a recorded peer stub | {len(stub)} | {pct(len(stub), n)} |")
    o.append(f"| Built, not yet proven | {len(unproven)} | {pct(len(unproven), n)} |")
    o.append(f"| Not built | {len(unbuilt)} | {pct(len(unbuilt), n)} |")
    o.append(
        '| Can start now (the tracker\'s own count of "Yes") '
        f"| {len(start)} | {pct(len(start), n)} |"
    )
    o.append("")
    o.append("**By slice**\n")
    o.append("| Slice | Rows | Built | Proven | Built | Proven |\n|---|---:|---:|---:|---|---|")
    for k, name in SLICES.items():
        v = [r for r in svc if str(r["id"]).startswith(k + ".")]
        b = sum(bool(r["built"]) for r in v)
        p = sum(bool(r["proven"]) for r in v)
        o.append(
            f"| {k} {name} | {len(v)} | {b} | {p} "
            f"| `{bar(100 * b / len(v))}` {pct(b, len(v))} "
            f"| `{bar(100 * p / len(v))}` {pct(p, len(v))} |"
        )
    o.append("")
    o.append(
        f"**What the {len(unbuilt)} unbuilt rows wait on** "
        "(a row can name more than one, so the counts overlap)\n"
    )
    o.append("| Waits on | Rows | Share of unbuilt | Which |\n|---|---:|---:|---|")
    for label, ids in labelled(unbuilt, WAITS, "start", "Other"):
        o.append(f"| {label} | {len(ids)} | {pct(len(ids), len(unbuilt))} | {', '.join(ids)} |")
    o.append("")
    o.append(
        f"**What the {len(unproven)} built-but-unproven rows need before they can be proven** "
        "(overlapping)\n"
    )
    o.append("| Needs | Rows | Share | Which |\n|---|---:|---:|---|")
    for label, ids in labelled(
        unproven,
        NEEDS,
        "proven_when",
        "Other real runs (a retry, a burst, a stuck version, a long parse, a log scan)",
    ):
        o.append(f"| {label} | {len(ids)} | {pct(len(ids), len(unproven))} | {', '.join(ids)} |")
    o.append("")
    tc = test_counts()
    o.append("**Counted in the repository**\n")
    o.append("| What | Count |\n|---|---|")
    if tc:
        total, folders = tc
        parts = ", ".join(f"{k} {v}" for k, v in sorted(folders.items(), key=lambda kv: -kv[1]))
        o.append(f"| Tests collected | {total} ({parts}) |")
    own = [
        p
        for p in (ROOT / "src").rglob("*.py")
        if "corpusscope" not in p.parts and "langconfig" not in p.parts
    ]
    o.append(
        "| Own source files (the vendored `corpusscope` and `langconfig` are not counted) "
        f"| {len(own)} |"
    )
    o.append(
        f"| Migrations (up and down pairs) "
        f"| {len(list((ROOT / 'migrations/corpus').glob('*.up.sql')))} |"
    )
    o.append(
        f"| Event schemas in `schemas/events` "
        f"| {len(list((ROOT / 'schemas/events').glob('*.json')))} |"
    )
    o.append("")
    dec, oq = lld_counts()
    td, to = sum(dec.values()), sum(oq.values())
    o.append("**Design: the Ingestion LLD's registers**\n")
    o.append("| Register | Total | Settled | Proposed or open | Other |\n|---|---:|---|---|---|")
    d_ok, d_pr = dec.get("decided or agreed", 0), dec.get("proposed", 0)
    o.append(
        f"| Decisions | {td} | {d_ok} ({pct(d_ok, td)}) decided or agreed "
        f"| {d_pr} ({pct(d_pr, td)}) proposed | {td - d_ok - d_pr} superseded or deferred |"
    )
    q_ok, q_pr = oq.get("resolved", 0), oq.get("proposed", 0)
    o.append(
        f"| Open questions | {to} | {q_ok} ({pct(q_ok, to)}) resolved "
        f"| {to - q_ok} ({pct(to - q_ok, to)}) open or proposed | {q_pr} of those proposed |"
    )
    o.append("")
    o.append(
        f"**Ingestion Workers (parked): {len(wk)} rows, {sum(bool(r['built']) for r in wk)} built, "
        f"{sum(bool(r['proven']) for r in wk)} proven.** "
        "Its LLD is a draft; see the workers repository."
    )
    return "\n".join(o)


def main() -> int:
    """Rewrite the block, or with --check only report whether it is out of date."""
    text = TRACKER.read_text()
    new = f"{START}\n{block()}\n{END}"
    if START in text and END in text:
        a, b = text.index(START), text.index(END) + len(END)
        updated = text[:a] + new + text[b:]
    else:
        print("markers not found in the tracker", file=sys.stderr)
        return 2
    if "--check" in sys.argv:
        if updated != text:
            print("status block is out of date: run `make tracker-status`", file=sys.stderr)
            return 1
        return 0
    TRACKER.write_text(updated)
    print("status block refreshed")
    return 0


if __name__ == "__main__":
    sys.exit(main())
