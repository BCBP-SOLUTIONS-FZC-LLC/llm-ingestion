"""Import-graph rules: layering and LLD 3.2 DEP-1 to DEP-4, DEP-6 and DEP-8 to DEP-11 (CI-1)."""

from __future__ import annotations

import ast
import re
import sys
from collections.abc import Iterator
from pathlib import Path

SRC = Path(__file__).resolve().parents[2] / "src"
STDLIB = set(sys.stdlib_module_names)
VENDORED_THIRD_PARTY = {"pydantic", "qdrant_client"}
APPLICATION_PLATFORM_IMPORTS = ("fastapicommon.logging",)
SHARED_LEAF_PACKAGES = ("langconfig",)
HTTP_CLIENTS = ("httpx", "requests", "aiohttp", "urllib3")
HTTP_HOME = "ingestion.infrastructure"
QDRANT_HOMES = ("ingestion.infrastructure.qdrant", "ingestion.corpusscope")
# DEP-4 (the TL's rule, 16 December 2026): every database connection, setting and operation goes
# through pgcommon, so no driver is imported anywhere in the service, ``infrastructure`` included.
DB_DRIVERS = ("asyncpg", "psycopg", "psycopg2", "sqlalchemy")
# Object storage is not an events concern: the AWS SDK stays allowed in its one future home.
AWS_SDKS = ("boto3", "botocore", "aioboto3")
AWS_HOME = "ingestion.infrastructure.storage"
# DEP-9 (the TL's rule): events, the outbox and the dedup ledger go through eventcommon only. No SQL
# names its tables; their schemas and statements are the library's.
EVENT_TABLE_SQL = re.compile(
    r"(INSERT\s+INTO|FROM|UPDATE|DELETE\s+FROM|JOIN)\s+(\w+\.)?"
    r"(processed_events|outbox_events|outbox_dead_letters)\b",
    re.IGNORECASE,
)
ENGINE = "ingestion.engine"
# DEP-10: the workflow starter is the one module that imports temporalio (the engine never does,
# WD-4); it starts the workers' workflows by name and imports none of their code.
TEMPORAL_HOME = "ingestion.infrastructure.temporal"
# DEP-11: no cipher code of ours. Platform's `platform_encryption` does the key unwrap and the
# verifying decrypt (LLD 7.3, 14.3) and is imported by one module; no cipher package is imported.
ENCRYPTION_HOME = "ingestion.infrastructure.decrypt"
CIPHER_LIBS = ("cryptography", "Crypto", "Cryptodome", "nacl")
# DEP-8: logs, metrics and traces go through fastapicommon only (the TL's rule, 16 December 2026).
OBSERVABILITY_LIBS = ("logging", "structlog", "prometheus_client", "opentelemetry")

Sources = dict[str, str]


def load_sources() -> Sources:
    """Every module under ``src/ingestion``, keyed by dotted name."""
    out: Sources = {}
    for path in sorted((SRC / "ingestion").rglob("*.py")):
        parts = list(path.relative_to(SRC).with_suffix("").parts)
        if parts[-1] == "__init__":
            parts.pop()
        out[".".join(parts)] = path.read_text(encoding="utf-8")
    return out


def imports(module: str, source: str) -> Iterator[str]:
    """Absolute dotted names imported by ``module`` (relative imports resolved)."""
    for node in ast.walk(ast.parse(source)):
        if isinstance(node, ast.Import):
            yield from (alias.name for alias in node.names)
        elif isinstance(node, ast.ImportFrom):
            if node.level:
                base = module.split(".")[: -node.level]
                yield ".".join([*base, *([node.module] if node.module else [])])
            elif node.module:
                yield node.module
                yield from (f"{node.module}.{alias.name}" for alias in node.names)


def layer_of(module: str) -> str | None:
    """Second dotted part of an ``ingestion.*`` module, else None."""
    parts = module.split(".")
    return parts[1] if len(parts) > 1 and parts[0] == "ingestion" else None


def under(name: str, prefixes: tuple[str, ...] | str) -> bool:
    """Whether ``name`` is one of the dotted prefixes or inside one."""
    prefixes = (prefixes,) if isinstance(prefixes, str) else prefixes
    return any(name == p or name.startswith(p + ".") for p in prefixes)


def allowed_layer_import(layer: str, target: str) -> bool:
    """Layer rules for one import ``target`` made from ``layer`` (LLD 3.1 table)."""
    top = target.split(".")[0]
    if layer == "domain":
        return top in STDLIB or under(target, "ingestion.domain")
    if layer == "application":
        return (
            top in STDLIB
            or under(target, ("ingestion.domain", "ingestion.application"))
            or under(target, APPLICATION_PLATFORM_IMPORTS)
            or under(target, SHARED_LEAF_PACKAGES)
        )
    if layer == "infrastructure":
        return not under(target, "ingestion.presentation")
    if layer == "corpusscope":
        return (
            top in STDLIB or top in VENDORED_THIRD_PARTY or under(target, "ingestion.corpusscope")
        )
    return True


def prints(source: str) -> bool:
    """Whether ``source`` calls the built-in ``print``."""
    return any(
        isinstance(n, ast.Call) and isinstance(n.func, ast.Name) and n.func.id == "print"
        for n in ast.walk(ast.parse(source))
    )


def violations(sources: Sources) -> list[str]:
    """All layering, DEP-1 to DEP-4, DEP-6 and DEP-8 to DEP-11 violations across ``sources``."""
    found: list[str] = []
    for module, source in sources.items():
        layer = layer_of(module)
        if prints(source):
            found.append(f"DEP-8: {module} calls print")
        if EVENT_TABLE_SQL.search(source):
            found.append(f"DEP-9: {module} names an eventcommon table in SQL")
        for target in sorted(set(imports(module, source))):
            if layer and not allowed_layer_import(layer, target):
                found.append(f"layering: {module} ({layer}) imports {target}")
            if under(target, "qdrant_client") and not under(module, QDRANT_HOMES):
                found.append(f"DEP-1: {module} imports {target}")
            if any(under(target, c) for c in HTTP_CLIENTS) and not under(module, HTTP_HOME):
                found.append(f"DEP-2: {module} imports HTTP client {target}")
            if any(under(target, d) for d in DB_DRIVERS):
                found.append(f"DEP-4: {module} imports database driver {target}")
            if any(under(target, d) for d in AWS_SDKS) and not under(module, AWS_HOME):
                found.append(f"DEP-4: {module} imports AWS SDK {target}")
            if under(target, OBSERVABILITY_LIBS):
                found.append(f"DEP-8: {module} imports {target}")
            if under(target, "temporalio") and under(module, ENGINE):
                found.append(f"WD-4: {module} imports {target}")
            elif under(target, "temporalio") and not under(module, TEMPORAL_HOME):
                found.append(f"DEP-10: {module} imports {target}")
            if under(target, "llm_ingestion_workers"):
                found.append(f"DEP-10: {module} imports the workers' code {target}")
            if under(target, ENGINE) and not under(module, ENGINE):
                found.append(f"DEP-6: {module} imports {target}")
            if under(target, "platform_encryption") and not under(module, ENCRYPTION_HOME):
                found.append(f"DEP-11: {module} imports {target}")
            if under(target, CIPHER_LIBS):
                found.append(f"DEP-11: {module} imports the cipher package {target}")
    return found


def test_real_tree_has_no_violations() -> None:
    assert violations(load_sources()) == []


def test_checker_catches_a_bad_layer_import() -> None:
    bad = {"ingestion.domain.x": "from ingestion.infrastructure import y\n"}
    assert violations(bad) == [
        "layering: ingestion.domain.x (domain) imports ingestion.infrastructure",
        "layering: ingestion.domain.x (domain) imports ingestion.infrastructure.y",
    ]


def test_checker_catches_qdrant_outside_its_home() -> None:
    bad = {"ingestion.application.x": "import qdrant_client\n"}
    assert any(v.startswith("DEP-1") for v in violations(bad))


def test_checker_catches_http_client_outside_infrastructure() -> None:
    bad = {"ingestion.presentation.x": "import httpx\n"}
    assert any(v.startswith("DEP-2") for v in violations(bad))


def test_checker_catches_a_database_driver_anywhere_and_the_aws_sdk_outside_storage() -> None:
    for module in ("ingestion.application.x", "ingestion.infrastructure.x"):
        for drv in ("asyncpg", "psycopg", "sqlalchemy"):
            assert any(v.startswith("DEP-4") for v in violations({module: f"import {drv}\n"}))
    assert any(
        v.startswith("DEP-4") for v in violations({"ingestion.infrastructure.x": "import boto3\n"})
    )
    assert not violations({"ingestion.infrastructure.storage.s3": "import boto3\n"})


def test_checker_catches_sql_on_the_tables_eventcommon_owns() -> None:
    for sql in (
        "INSERT INTO ingestion.processed_events (event_id) VALUES ($1)",
        "select 1 from outbox_events",
        "DELETE FROM ingestion.outbox_dead_letters",
    ):
        bad = {"ingestion.infrastructure.x": f'Q = "{sql}"\n'}
        assert any(v.startswith("DEP-9") for v in violations(bad)), sql
    ok = {
        "ingestion.infrastructure.x": 'EXEMPT = frozenset({"processed_events", "outbox_events"})\n'
    }
    assert not any(v.startswith("DEP-9") for v in violations(ok))


def test_checker_catches_temporal_in_the_engine() -> None:
    bad = {"ingestion.engine.x": "import temporalio\n"}
    assert any(v.startswith("WD-4") for v in violations(bad))


def test_checker_confines_temporalio_to_the_starter_and_refuses_the_workers_code() -> None:
    for module in (
        "ingestion.application.x",
        "ingestion.presentation.x",
        "ingestion.infrastructure.x",
    ):
        assert any(v.startswith("DEP-10") for v in violations({module: "import temporalio\n"})), (
            module
        )
    assert any(
        v.startswith("DEP-10")
        for v in violations({TEMPORAL_HOME: "import llm_ingestion_workers\n"})
    )
    assert not violations({TEMPORAL_HOME: "from temporalio.client import Client\n"})


def test_checker_confines_platform_encryption_to_one_module_and_refuses_cipher_packages() -> None:
    for module in ("ingestion.application.x", "ingestion.infrastructure.x", "ingestion.engine.x"):
        bad = violations({module: "from platform_encryption import envelope\n"})
        assert any(v.startswith("DEP-11") for v in bad), module
    for lib in ("cryptography.hazmat.primitives.ciphers.aead", "Crypto.Cipher", "nacl.secret"):
        for module in (ENCRYPTION_HOME, "ingestion.domain.x"):
            assert any(v.startswith("DEP-11") for v in violations({module: f"import {lib}\n"})), (
                module,
                lib,
            )
    assert not violations({ENCRYPTION_HOME: "from platform_encryption import envelope\n"})


def test_checker_catches_the_engine_imported_from_the_service() -> None:
    bad = {"ingestion.presentation.x": "from ingestion.engine import y\n"}
    assert any(v.startswith("DEP-6") for v in violations(bad))


def test_vendored_corpusscope_imports_only_its_allowed_set() -> None:
    bad = {"ingestion.corpusscope.x": "import httpx\n"}
    assert any(v.startswith("layering") for v in violations(bad))


def test_checker_catches_a_logging_metrics_or_tracing_library_and_print() -> None:
    for lib in ("logging", "structlog", "prometheus_client", "opentelemetry.trace"):
        bad = {"ingestion.application.x": f"import {lib}\n"}
        assert any(v.startswith("DEP-8") for v in violations(bad)), lib
    assert any(v.startswith("DEP-8") for v in violations({"ingestion.application.x": "print(1)\n"}))
    ok = {"ingestion.infrastructure.x": "from fastapicommon.logging import get_logger\n"}
    assert not any(v.startswith("DEP-8") for v in violations(ok))
