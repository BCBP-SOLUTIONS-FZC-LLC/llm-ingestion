"""Settings (LLD 16): read once at start; a missing address is an error outside local, dev and test.

Each key's environment variable is the key in upper snake case. Addresses have no default (CFG-1):
in a local, dev or test run they may be left unset; anywhere else, including an unset ``APP_ENV``,
the service refuses to start and names every missing key at once.
"""

from __future__ import annotations

import os
from typing import Literal

from fastapicommon.config import PlatformSettings
from pydantic import PositiveInt, model_validator

LOCAL_ENVIRONMENTS = ("local", "dev", "test")
REQUIRED_OUTSIDE_LOCAL = (
    "tender_queue_url",
    "iam_purge_queue_url",
    "rg_base_url",
    "gateway_base_url",
    "openbao_addr",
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
NOT_NEEDED_BY_ERASE = ("openbao_addr",)


class ConfigError(RuntimeError):
    """Raised at start-up when a setting is missing or would silently weaken a control."""


def aws_endpoint_variables() -> list[str]:
    """The SDK's endpoint overrides set in the environment (``AWS_ENDPOINT_URL[_<SVC>]``).

    ``botocore`` and ``eventcommon`` read them without asking us.
    """
    return sorted(k for k, v in os.environ.items() if k.startswith("AWS_ENDPOINT_URL") and v)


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
    # The key service is OpenBao's transit engine, called through Platform's `platform-encryption`
    # library (LLD 14.3). The variable names are the library's own (the ones Tender, Company Records
    # and the departure job read too), so one deployment environment reads the same everywhere.
    # The address of OpenBao: `https://` outside a local environment (the library refuses `http://`).
    openbao_addr: str | None = None
    # The CA that signed OpenBao's certificate; the library requires it outside a local environment.
    openbao_ca_file: str | None = None
    # The Kubernetes auth role this workload logs in with (Platform's to name, OQ-9). The service
    # account token is read fresh from its default path for every login.
    openbao_auth_role: str | None = None
    # A file holding an OpenBao token: LOCAL ONLY. The library refuses it unless `APP_ENV` is
    # `local` (not `dev`: only `local` and `dev-local` count as local to it).
    # `make openbao-dev-token` writes one for the compose stack.
    openbao_token_file: str | None = None
    transit_mount: str = "transit"
    # The transit key that wraps a tenant's document data keys, for the `documents` purpose: the
    # library's name for it is `TRANSIT_DOCUMENT_KEY_TEMPLATE`. `tender-document-{tenant_id}` is
    # Platform's proposed name and is NOT confirmed (docs/open-items/platform.md); Tender's current
    # test objects are wrapped under `tender-erasure-{tenant_id}` in another context and cannot be
    # opened by the library at all (docs/open-items/tender.md).
    transit_document_key_template: str = "tender-document-{tenant_id}"
    key_service_timeout_s: PositiveInt = 5  # key.timeout_s: one attempt of one call (LLD 16)
    # IAM's address, for the I-17 check before a tenant purge (ID-38): the erase worker's setting
    # only. `engine.bootstrap.build` builds the client from it for `erase_should_proceed` (EA-8);
    # unset, a tenant erase refuses.
    iam_base_url: str | None = None
    domain_profile_base_url: str | None = None
    qdrant_url: str | None = None
    # Our own working bucket (LLD 4.6: `{bucket}/{tenant_id}/ingestion/{document_version_id}/...`):
    # the intermediates the erase deletes, with every version and delete marker (LLD 8.2, 8.5).
    s3_bucket: str | None = None
    # Tender's bucket, where the handover's `object_key` lives. The event carries no bucket name
    # (schemas/events/tender_document_version_received.json), so it is a setting; unset means the
    # source is read from `s3_bucket`. Which bucket Tender writes to is open (open-items/tender.md).
    source_bucket: str | None = None
    ledger_bucket: str | None = None
    # An S3 emulator's address (floci). Local, dev and test only: refused anywhere else, so an
    # emulator can never be the storage of a real environment. Credentials are the SDK's default
    # chain, never a setting (SEC-14).
    s3_endpoint_url: str | None = None
    aws_region: str | None = None
    s3_timeout_s: PositiveInt = 30  # s3.part_timeout_s, a design default (LLD 16)
    valkey_url: str | None = None
    database_url: str | None = None
    migration_database_url: str | None = None  # direct to Postgres, never PgBouncer
    # The worker role's DSN (``ing_activity_login`` behind PgBouncer) for the two steps the service
    # process runs that ``ing_app`` cannot: the visibility step after a delete or restore, and the
    # in-place role change (``chunk`` is read-only for the service role, LLD 3.3). Required to run
    # the queue consumers; the process refuses to start them without it.
    activity_database_url: str | None = None
    temporal_address: str | None = (
        None  # the cluster frontend; the starter's, not required to build the engine
    )
    temporal_namespace: str | None = None
    # mTLS of the starter (Workers LLD 13.4: one certificate for this service); both or none.
    temporal_tls_cert_path: str | None = None
    temporal_tls_key_path: str | None = None
    temporal_task_queue_ingest: str = "llm-ingestion"
    temporal_task_queue_erase: str = "llm-ingestion-erase"

    workflow_bound_s: PositiveInt = 14_400  # workflow.bound_s, a design default (LLD 16)
    hold_liveness_bound_s: PositiveInt = 86_400  # hold.liveness_bound_s, a design default (ST-2)
    cancel_ack_timeout_s: PositiveInt = 60  # cancel.ack_timeout_s, a design default (ST-4)
    sweep_j2_interval_s: PositiveInt = 60  # sweep.j2.interval_s: J2 starts a version older than it
    # The erasure ledger's Object Lock (LLD 8.6): compliance mode and 1 year are Platform's answer
    # (PE-OQ-18); governance exists for a bucket Platform provisions that way until Legal answers.
    ledger_lock_mode: Literal["COMPLIANCE", "GOVERNANCE"] = "COMPLIANCE"
    ledger_retention_days: PositiveInt = 365
    # parse.schedule_to_close_s: one budget for every attempt of parse, below workflow.bound_s
    # (ID-39). The number is open (owner); unset means the activity has no budget yet.
    parse_schedule_to_close_s: PositiveInt | None = None
    parse_start_to_close_s: PositiveInt = 7_200  # one attempt (workers LLD §5.6)
    parse_attempts: PositiveInt = 3
    # The parser sandbox's hard caps (LLD 7.3, SEC-18). LLD 16 says "to be measured"; these are
    # PROVISIONAL design defaults so that parse can run, not measurements (tracker 4b).
    parse_max_pages: PositiveInt = 2_000
    parse_max_decompressed_bytes: PositiveInt = 1_073_741_824  # 1 GiB: the LLD's largest document
    parse_max_expansion_ratio: PositiveInt = 100
    parse_max_child_seconds: PositiveInt = 3_600
    parse_child_memory_bytes: PositiveInt = 4_294_967_296
    parse_max_output_bytes: PositiveInt = 268_435_456
    parse_near_empty_chars: PositiveInt = 20  # parse.near_empty_chars (design default)
    parse_max_unreadable_page_ratio: float = 0.5  # parse.max_unreadable_page_ratio (design default)
    # Lane B. `parse.ocr_dpi` and `parse.ocr_max_pixels` are "to be measured" (LLD 16): the values
    # here are PROVISIONAL and were measured on nothing. The model version is part of the page
    # cache key and has no default: OCR does not run without it.
    parse_ocr_dpi: PositiveInt = 150
    parse_ocr_max_pixels: PositiveInt = 2_500_000
    parse_ocr_model_version: str | None = None
    parse_ocr_heartbeat_s: float = 10.0  # side-task heartbeat during a model call
    ocr_path: str = "/v1/chat/completions"  # R&G's answer of 22 December 2026 (local, unmerged)
    ocr_timeout_s: PositiveInt = (
        310  # above the route's 300 s (R&G's answer), so the route ends first
    )
    ocr_attempts: PositiveInt = 3
    # R&G's embedding profile catalogue file (their `embedding-profiles.json`): the profile record
    # the chunk and embed_store functions read by the id C-I1 returned. Interim, R&G's own file.
    embedding_profiles_file: str | None = None
    chunk_max_tokens: PositiveInt | None = None  # chunk.max_tokens; unset means the profile's cap

    # Where the outbox relay publishes (LLD 11.1, `llm.document.events`). Not required to build the
    # engine; the relay refuses to start without it.
    document_events_topic_arn: str | None = None
    # The Glue schema registry that frames our events (LLD 11.2); unset means plain JSON, unframed.
    glue_registry_name: str | None = None
    # Wait before a tenant purge deletes (LLD 8.4, ID-26, a design default inside R&G's 7 days).
    tenant_purge_soak_days: PositiveInt = 3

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
    def _no_emulator_outside_local(self) -> Settings:
        """An emulator's address is refused anywhere but a local, dev or test run (LLD 16)."""
        if self.environment in LOCAL_ENVIRONMENTS:
            return self
        named = ["S3_ENDPOINT_URL"] if self.s3_endpoint_url else []
        named += aws_endpoint_variables()
        if named:
            raise ValueError(
                f"an AWS endpoint override is refused when APP_ENV={self.environment!r} "
                f"(emulators are for local, dev and test only): {', '.join(named)}"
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
