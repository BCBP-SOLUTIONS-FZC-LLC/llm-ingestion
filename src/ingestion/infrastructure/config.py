"""Settings (LLD 16): read once at start; a missing address is an error outside local, dev and test.

Each key's environment variable is the key in upper snake case. Addresses have no default (CFG-1):
in a local, dev or test run they may be left unset; anywhere else, including an unset ``APP_ENV``,
the service refuses to start and names every missing key at once.
"""

from __future__ import annotations

from typing import Literal

from fastapicommon.config import PlatformSettings
from pydantic import PositiveInt, SecretStr, model_validator

LOCAL_ENVIRONMENTS = ("local", "dev", "test")
REQUIRED_OUTSIDE_LOCAL = (
    "tender_queue_url",
    "iam_purge_queue_url",
    "rg_base_url",
    "gateway_base_url",
    "key_service_base_url",
    "domain_profile_base_url",
    "qdrant_url",
    "s3_bucket",
    "ledger_bucket",
    "valkey_url",
    "database_url",
    "migration_database_url",
    "temporal_namespace",
)
# A worker pod reads no queue, runs no migration and, on the erase role, holds no key-service
# address (Ingestion Workers LLD IWS-12). `WORKER_ROLE` names the pod's role; every other key
# stays required.
NOT_NEEDED_BY_A_WORKER = ("tender_queue_url", "iam_purge_queue_url", "migration_database_url")
NOT_NEEDED_BY_ERASE = ("key_service_base_url",)


class ConfigError(RuntimeError):
    """Raised at start-up when a setting is missing or would silently weaken a control."""


class Settings(PlatformSettings):
    """All configuration of the service (LLD 16). Only the keys the built slices use are here."""

    app_name: str = "llm-ingestion"
    # Set only by an Ingestion Workers pod (the same variable its own settings read). Unset is the
    # API process, which needs every address. A value other than ingest or erase is refused.
    worker_role: Literal["ingest", "erase"] | None = None
    observability_domain: str = "llm"  # the platform vocabulary entry for the LLM subsystem

    tender_queue_url: str | None = None
    iam_purge_queue_url: str | None = None
    rg_base_url: str | None = None
    gateway_base_url: str | None = None
    key_service_base_url: str | None = None  # the platform OpenBao (Tender B6; Platform, open)
    key_service_token: SecretStr | None = None  # identity and policy are Platform's (OQ-9)
    key_service_timeout_s: PositiveInt = 5  # key service 5 s (LLD 9)
    # The transit key that wraps a tenant's data keys. The default is Tender's name, which its test
    # object is wrapped under; Platform's approved design grants Ingestion decrypt on
    # `tender-document-{tenant_id}` and refuses `tender-erasure-*`, so production sets this once
    # Tender and Platform agree (LLD 14.3, docs/open-items/platform.md P5).
    key_service_key_name: str = "tender-erasure-{tenant_id}"
    # IAM's address, for the I-17 check before a tenant purge (ID-38): the erase worker's setting
    # only. `engine.bootstrap.build` builds the client from it for `erase_should_proceed` (EA-8);
    # unset, a tenant erase refuses.
    iam_base_url: str | None = None
    domain_profile_base_url: str | None = None
    qdrant_url: str | None = None
    s3_bucket: str | None = None
    ledger_bucket: str | None = None
    valkey_url: str | None = None
    database_url: str | None = None
    migration_database_url: str | None = None  # direct to Postgres, never PgBouncer
    temporal_namespace: str | None = None
    temporal_task_queue_ingest: str = "llm-ingestion"
    temporal_task_queue_erase: str = "llm-ingestion-erase"

    workflow_bound_s: PositiveInt = 14_400  # workflow.bound_s, a design default (LLD 16)
    # parse.schedule_to_close_s: one budget for every attempt of parse, below workflow.bound_s
    # (ID-39). The number is open (owner); unset means the activity has no budget yet.
    parse_schedule_to_close_s: PositiveInt | None = None
    parse_start_to_close_s: PositiveInt = 7_200  # one attempt (workers LLD §5.6)
    parse_attempts: PositiveInt = 3

    dr_mode: bool = False  # ID-24: set by the operator before traffic returns after a restore

    pg_max_conns: PositiveInt = 10  # must equal PgBouncer's pool size (LLD 17.2)

    embed_timeout_s: PositiveInt = (
        120  # embed.timeout_s: the route's 120 s (LLD EM-1), not R&G's 300 ms
    )
    embed_attempts: PositiveInt = 3  # a design default: 5xx and timeouts, then a hold (EM-6)
    embed_batch_size: PositiveInt | None = None  # required to embed: no limit is stated (OQ-129)
    embed_path: str = "/v1/embeddings"  # R&G, commit 05e884e
    qdrant_timeout_s: PositiveInt = 30  # qdrant.timeout_s, a design default (LLD 16)
    rg_timeout_s: float = 5.0  # rg.timeout_s, a design default (LLD 16)

    # A string on purpose: pgcommon reads booleans leniently, we require exactly "true" (RLS-3).
    pg_bouncer_mode: str = "true"

    @model_validator(mode="after")
    def _parse_budget_fits_the_bound(self) -> Settings:
        """ID-39: all attempts of parse together must end before J1's workflow bound."""
        budget = self.parse_schedule_to_close_s
        if budget is not None and budget >= self.workflow_bound_s:
            raise ValueError(
                f"parse_schedule_to_close_s ({budget}) must be below workflow_bound_s "
                f"({self.workflow_bound_s}): the budget covers every attempt (ID-39)"
            )
        return self

    @model_validator(mode="after")
    def _required_outside_local(self) -> Settings:
        if self.environment in LOCAL_ENVIRONMENTS:
            return self
        skip: tuple[str, ...] = ()
        if self.worker_role:
            skip = NOT_NEEDED_BY_A_WORKER
            if self.worker_role == "erase":
                skip += NOT_NEEDED_BY_ERASE
        missing = [
            k.upper() for k in REQUIRED_OUTSIDE_LOCAL if k not in skip and not getattr(self, k)
        ]
        if missing:
            raise ValueError(
                f"required settings missing (APP_ENV={self.environment!r}): {', '.join(missing)}"
            )
        return self


def assert_isolation_config(settings: Settings) -> None:
    """Refuse to start unless ``PG_BOUNCER_MODE`` is exactly ``true`` (RLS-3, LLD 17.1)."""
    if settings.pg_bouncer_mode != "true":
        raise ConfigError(
            f"PG_BOUNCER_MODE must be exactly 'true' (got {settings.pg_bouncer_mode!r}): "
            "the tenant setting is bound per transaction and needs a transaction-mode pooler"
        )
