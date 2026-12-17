"""CI gates, the counterparts of R&G's route-check and error-contract-check (LLD 5.2, 22.1).

The contract files are kept by hand today (CI-4 would generate them), so these two checks are what
stops the code, ``docs/swagger/openapi.yaml`` and the LLD from drifting apart.
"""

from __future__ import annotations

import re
from pathlib import Path

import yaml

from ingestion.infrastructure.config import Settings
from ingestion.presentation import errors, main

ROOT = Path(__file__).resolve().parents[2]
SETTINGS = Settings(_env_file=None, environment="test", enable_metrics=False)  # type: ignore[call-arg]
# FastAPI's own documentation routes are not part of the contract.
DOC_ROUTES = frozenset({"/docs", "/docs/oauth2-redirect", "/openapi.json", "/redoc"})
# Documented, not hosted: promotion (I-6 to I-8) is out of launch (LLD 10.3, decision D-7).
NOT_BUILT = frozenset(
    {
        ("POST", "/api/v1/internal/promotions"),
        ("GET", "/api/v1/internal/promotions/{migration_id}"),
        ("POST", "/api/v1/internal/promotions/{migration_id}/source-delete"),
    }
)


def hosted() -> set[tuple[str, str]]:
    app = main.create_app(SETTINGS, None, None, None)  # type: ignore[arg-type]
    out: set[tuple[str, str]] = set()
    for r in app.routes:
        if hasattr(r, "effective_route_contexts"):  # an included router is one opaque entry
            for ctx in r.effective_route_contexts():
                out |= {(m, ctx.path) for m in getattr(ctx.original_route, "methods", ())}
        elif hasattr(r, "methods"):
            out |= {(m, r.path) for m in r.methods}
    return {(m, p) for m, p in out if m != "HEAD" and p not in DOC_ROUTES}


def documented() -> set[tuple[str, str]]:
    doc = yaml.safe_load((ROOT / "docs/swagger/openapi.yaml").read_text())
    verbs = {"get", "post", "put", "delete", "patch"}
    return {(v.upper(), p) for p, ops in doc["paths"].items() for v in ops if v in verbs}


def test_every_hosted_route_has_one_openapi_operation_and_no_other_does() -> None:
    docs = documented()
    assert hosted() == docs - NOT_BUILT, {
        "hosted but not documented": sorted(hosted() - docs),
        "documented but not hosted": sorted(docs - NOT_BUILT - hosted()),
    }
    assert NOT_BUILT <= docs, "an out-of-launch route that is no longer documented"


def test_the_conflict_codes_of_the_code_the_lld_and_the_openapi_are_the_same_three() -> None:
    lld = (ROOT / "docs/lld/llm-ingestion-lld.md").read_text()
    in_lld = set(re.findall(r"^\| 409 \| `([A-Z_]+)` \|[^|]*\| I-1 \|$", lld, re.MULTILINE))
    in_code = set(errors.CONFLICTS)
    doc = yaml.safe_load((ROOT / "docs/swagger/openapi.yaml").read_text())
    text = yaml.safe_dump(doc["paths"]["/internal/reindex/{document_version_id}"]["post"])
    in_openapi = {c for c in in_code if c in text}
    assert in_code == in_lld == in_openapi, (in_code, in_lld, in_openapi)
    assert len(in_code) == 3
