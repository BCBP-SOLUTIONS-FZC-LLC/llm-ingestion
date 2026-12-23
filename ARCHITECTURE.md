# Architecture

This is a map of the Ingestion Service for someone about to change it. The design and every decision ID (`D-`, `ID-`, `OQ-`, `ST-`, `INT-`, `DEP-`) are in [`docs/lld/llm-ingestion-lld.md`](docs/lld/llm-ingestion-lld.md); this file does not restate them. What is built, and how it was proven, is in [`docs/build-tracker.md`](docs/build-tracker.md): read the tracker before assuming a stage below exists.

**What the service does.** Tender stores an encrypted upload and tells us with an event. We read the file, decrypt it with a key the platform key service unwraps, parse it, chunk it, embed the chunks through the Model Gateway, and index them in Postgres and Qdrant, where R&G's retrieval finds them. We also erase, hide and restore what we hold when Tender or IAM says so. There is no upload route (LLD 2.2).

## Layer model

One deployable image with one process role (HTTP routes, queue consumers, outbox relay). The activities run in a separate deployment, the Ingestion workers, from their own repository (`llm-ingestion-workers`, parked), which import `ingestion.engine`.

```
domain  ←  application  ←  infrastructure
                       ←  presentation
engine   (the workers' API; no temporalio; engine.bootstrap is the composition root)
corpusscope, langconfig   (vendored from R&G; outside the layers)
```

| Layer | Path | Holds | May import |
|---|---|---|---|
| `domain` | `src/ingestion/domain/` | state machine, version and chunk types, point-id function, intake rules, quarantine and hold reasons, key context | standard library and `ingestion.domain` only |
| `application` | `src/ingestion/application/` | use cases, ports (interfaces for stores, Gateway, R&G, key service, events), stage logic, sweeps | domain, application, `fastapicommon.logging` |
| `infrastructure` | `src/ingestion/infrastructure/` | Postgres repositories, Qdrant adapter, Gateway, R&G, IAM and key-service clients, outbox, sandbox, settings, metrics | anything except `presentation` |
| `presentation` | `src/ingestion/presentation/` | FastAPI app factory, routes, error mapping, identity | all |
| `engine` | `src/ingestion/engine/` | `delete_objects`, `delete_caches`, `erase_tenant`, the sweeps `sweep_j1` to `sweep_j8` and `list_tenants` (0.4.0), `admit_version`, `resolve_collection`, `quarantine_version`, `record_hold`, `release_hold`, `version_state`, `supersede_after_cancel`, `prepare_reindex`, `erase_should_proceed`, `list_open_work`, the erase steps and their models; `ENGINE_API_VERSION` | application; `bootstrap` also reaches infrastructure |

`tests/architecture/test_dependency_rules.py` checks the layer rules and DEP-1 to DEP-4 and DEP-6 by AST. DEP-5 (no R&G table) is a database-role rule; DEP-7 (no plaintext key leaves the decrypt function) is a review rule. The full list is LLD 3.2.

**The API process** is `presentation/serve.py` (`uvicorn --factory ingestion.presentation.serve:build_app`). It builds `create_app`'s collaborators from the settings: the service role's pool behind PgBouncer (with the tenant-binding probe at start-up), the status and re-index adapters, and a `/ready` that probes the database (a write transaction), Qdrant and the key service when their addresses are set. `create_app(settings, runner, status_repo, reindex)` stays as the tests build it. The queue consumers and the outbox relay run as tasks of the same process (`infrastructure/runtime.py`, `relay.py`) for every queue and topic whose address is set, with a queue and a Temporal probe in `/ready`; they are built and tested on floci (Built only, never Proven: Platform's queue and topic do not exist yet).

## Package dependency graph

```mermaid
graph TD
    presentation --> application
    presentation --> infrastructure
    infrastructure --> application
    application --> domain
    infrastructure --> domain
    engine --> application
    engine -. bootstrap .-> infrastructure
    infrastructure --> corpusscope
    application -. no .-> corpusscope
    corpusscope --> qdrant_client[qdrant_client]
    infrastructure --> platform[fastapicommon, pgcommon, eventcommon]
```

`qdrant_client` is imported only by `infrastructure/qdrant` and `corpusscope` (DEP-1). Every Qdrant filter is built by `corpusscope`, so a delete, scroll or count cannot widen past its tenant, tender, collection and generation.

## How a document moves

States (LLD 6.1). Only `indexed` versions are searchable, and only the one that wins the visibility rule (LLD 6.4).

```mermaid
stateDiagram-v2
    [*] --> received: S-01
    received --> parsing: S-02
    received --> quarantined: S-03
    parsing --> indexed: S-04
    parsing --> quarantined: S-05
    quarantined --> parsing: S-06
    received --> superseded: S-07
    parsing --> superseded: S-07
    indexed --> superseded: S-07
    quarantined --> superseded: S-07
    superseded --> indexed: S-09
    received --> purged: S-08
    parsing --> purged: S-08
    indexed --> purged: S-08
    quarantined --> purged: S-08
    superseded --> purged: S-08
    purged --> [*]
```

**Handover to searchable** (LLD 1.3, 7, 12.1):

1. Tender publishes `TenderDocumentVersionReceived` on `tender.events`; our queue `tender-llm-ingestion-q` receives it. The consumer validates it, deduplicates on `(event_id, consumer)`, writes the version `received` (S-01, row first) and starts one workflow per version (ST-4).
2. **Intake** (7.1): the consumer's handover rules (7.1.3: a purging tenant, a purged tombstone, a redelivery, a missing role, a logical-key clash, a superseded arrival), then eight checks in the workflow (7.1.4, cheapest first, first failure wins): the `object_key` carries the envelope's tenant, collection resolve, size, format, role against the Domain Profile's taxonomy, the key unwrap, the decrypted byte count and SHA-256 at the end of the stream, and a virus scan that exists in the design but is off.
3. **Collection** (7.2): C-I1 on R&G resolves or creates the collection. A version with no `tender_id` goes to the tenant's collection through the `TENANT_WIDE` sentinel.
4. **Decrypt and parse** (7.3): Platform's `platform-encryption` library unwraps the data key and decrypts and verifies the stream (`infrastructure/decrypt.py`, DEP-11: no cipher code of ours; built and tested, not yet called by a running process); the plaintext is parsed in a sandbox with memory and time limits.
5. **Chunk, enrich, embed, store** (7.4 to 7.7): chunks are embedded in batches through the Gateway (`x-payer`, `x-tenant-id`), then written to Postgres and Qdrant in the order of 7.7. The version becomes `indexed` (S-04) and `DocumentIndexed` is written to the outbox in the same transaction.
6. A failure at any stage **quarantines** the version with a closed reason (7.8, 22.2) and Tender may ask for a retry (`POST /internal/reindex/{id}`); a failure that is the service's own (a dependency down) is a **hold**, not a quarantine (22.3).

## Write flow and the transactional outbox

Every published event is written to the outbox table in the same transaction as the state change (INT-1); a relay publishes it to SNS. Two are not in the state-change transaction (LLD 11.3): `DocumentPurged` is written in the ledger-completion transaction, and `DocumentIndexed` in its own transaction at step 11 of the store. Consumers never trust a tenant in a payload: the tenant comes from the row.

| Direction | Queue or topic | Events |
|---|---|---|
| In | `tender-llm-ingestion-q` on `tender.events` | `TenderDocumentVersionReceived`, `Classified`, `RoleCorrected`, `Deleted`, `Restored`, `Purged`, `TenderRestricted`, `TenderPurged` (8) |
| In | Ingestion's purge queue on `iam.membership.events` (name open) | `TenantMembershipsPurged` (1) |
| Out | `llm.document.events` | `DocumentReceived`, `Indexed`, `Quarantined`, `Superseded`, `VisibilityChanged`, `Purged` (6) |

The JSON Schemas are in `schemas/events/` (15 files); `api/asyncapi.yaml` describes them. `tests/events/test_event_contracts.py` fails when the two disagree.

## Erase, hide, restore

- **Hide and restore** (8.1, 6.5) change what is searchable, not what is held.
- **Erase one version** (8.2, `TenderDocumentPurged`): a fence on the version row, then points per collection and generation, rows, objects; verified; then `DocumentPurged`, one per collection.
- **Erase a tender** (8.3, `TenderPurged`) and **a tenant** (8.4, `TenantMembershipsPurged`): the tenant purge waits for a soak and for IAM's answer on I-17 before it deletes anything (ID-38). A `404` proceeds; any other answer never purges.
- **The erasure ledger** is durable and lives in S3 under Object Lock (8.6), so a restored backup cannot bring erased data back: after a restore the ledger is replayed (sweep J8).

## Data model

Tables live in schema `ingestion` of the shared database `llm_corpus` (R&G owns the other schema and the shared roles). The migrations are `migrations/corpus/0000` to `0011`.

| Table | Holds |
|---|---|
| `document_version` | the version row and its state; the source of every event's tenant |
| `chunk` (partitions `chunk_p0` to `chunk_p7`) | one row per chunk, with the sentinel `tender_id` for tenant-level documents |
| `v_chunk_read_v1` | the versioned read view R&G's lexical search joins on (18 columns, LLD 4.3.2) |
| `quarantine`, `reindex_request` | failed versions with their reason; retry requests |
| `version_tombstone`, `pending_role` | a delete, restore, purge or role event that arrived before its version |
| `tenant_registry`, `erasure_ledger`, `c_i6_intent` | tenant state, the erase record, intents for R&G |
| `outbox_events`, `outbox_dead_letters`, `processed_events` | `eventcommon`'s outbox, and the `(event_id, consumer)` ledger. No SQL of ours names them (DEP-9): publishing is `eventcommon.outbox`, and every consumed event runs through `eventcommon.inbox.Store.process` behind the `Once` port |

Qdrant holds the vectors. Point ids are a pure function of the chunk's key (`domain/chunks.py`), so a retry writes the same points. The collections themselves belong to R&G: we ask for them through C-I1 and never create one.

## Row-level security

Every tenant table has `ENABLE` and `FORCE ROW LEVEL SECURITY` and policies on a transaction-local `app.tenant_id` (LLD 4.4). The setting is bound per transaction by `pgcommon`; a missing setting returns zero rows. A **session-wide** setting would leak across pooled PgBouncer backends, so `make rls-check` (CI-2) fails on any `SET app.tenant_id` that is not `SET LOCAL` or `set_config(..., true)`. Start-up refuses to run unless `PG_BOUNCER_MODE` is exactly `true`.

## Concurrency and idempotency

State changes are compare-and-set on `state`. Two transaction-level locks serialise the rest: an advisory lock on `(tenant, tender or sentinel, document_id)` for the visibility step, supersession and purge of a version, and `FOR UPDATE` on the version row for the write fence. Advisory locks are **transaction** locks, never session locks, because PgBouncer in transaction mode would reuse a session. Every consumer is idempotent on `(event_id, consumer)`.

## Failure domains

| Dependency down | Effect (LLD 13.5) |
|---|---|
| Model Gateway refuses on quota or residency | a hold (EM-6), an alert after a long hold; a wrong model version is a quarantine (`embed_failure`) |
| Key service | a hold; **never a quarantine for an outage**; access denied is not retried |
| R&G unreachable, or a suspended tenant (`409 FROZEN`) | a hold with backoff; the version stays `received` |
| Qdrant during store | a hold with an alert; the retry overwrites by id |
| Postgres | the consumer does not acknowledge; the message returns after its visibility timeout |
| Domain Profile Service | a hold when the role check cannot be made (7.1.4 check 5), never a default profile |
| Valkey | caches are bypassed; correctness never depends on them |
| IAM (I-17) | a tenant purge never starts (ID-38) |

A dependency that cannot answer is a specific error, never a default.

## Key invariants

`tests/unit`, `tests/isolation`, `tests/repository`, `tests/integration`, `tests/e2e` and `tests/peers` hold the checks. The index is LLD 24; the ones to know first: tenant isolation on both stores (ISO-1 to ISO-9); no `tender_id`, id or content in a log or a metric label (SEC-1, LLD 15.3); the sentinel is written on every tenant-level chunk, point and view row and never `NULL`; a version row keeps its own `NULL` (the sentinel goes only to R&G, Qdrant and the chunk side); erasure finishes (an erase activity never quarantines, INT-9).

## Observability

Metrics are `llm_ingestion_<metric>` with labels from the closed list of LLD 15.3 (`reason`, `stage`, `class`, `slo_class`, `store`, `event_type`, `code`, `hold_reason`, `lane`, `media_type`). Today the registry declares `events_consumed_total`, `events_published_total`, `quarantine_total` and the gauge `indexed_unnotified`; a metric is declared when the slice that emits it is built (`infrastructure/observability/metrics.py`). Everything goes through `fastapicommon` (DEP-8, the TL's rule, enforced by the architecture test): logs through `fastapicommon.logging`, metrics through `fastapicommon.metrics`, traces through `fastapicommon.telemetry`. `pgcommon`'s own logs and `db.query` spans are routed through the same two (its `Config.logger` and `Config.tracer`), and its `platform_db_*` series are registered at start-up, so one `/metrics` scrape carries the library's `platform_http_*` and `platform_db_*` with the `domain`, `service` and `environment` labels. The key-service client sends no trace headers, by Platform's rule. Every key unwrap writes one `key_unwrap` log line with tenant, version, key row id, purpose, key version, event id, outcome and correlation id, and never a key or a token. Alerts and runbooks (LLD 15.5, 15.6) are not built yet.

## Deployment

Migrations run as a pre-deploy Job and never on boot (LLD 17.1). The service refuses to start when a required setting is missing, when `PG_BOUNCER_MODE` is not `true`, when the tenant-setting probe fails, or when a pool's role is wrong. The Kubernetes identities (namespace `llm-ingestion`, ServiceAccount and pod label `llm-ingestion`) are a proposal until Platform confirms them (ID-37). `deploy/` holds only the local PgBouncer user list today. See [`VERSIONING.md`](VERSIONING.md) for what the image runs.

## Testing strategy

| Tier | What it proves | Run with |
|---|---|---|
| Unit and architecture | domain rules, layer rules, contracts, config, the engine's public shape | `make test` |
| Isolation | tenant A never sees tenant B on Postgres and Qdrant | `tests/isolation`, `tests/repository`, `tests/integration`, `tests/e2e` |
| Integration | the real stack: Postgres with RLS, PgBouncer, Qdrant, OpenBao, R&G's service, IAM's image, Tender's known-answer object | `make test-integration` |

No fakes: a test runs against the real service, or against a stub a peer's own team supplies and the tracker records. See [`CONTRIBUTING.md`](CONTRIBUTING.md).

## Consumer conformance checklist

What a consumer of our `Document*` events (R&G, Tender, Audit) must do (LLD 11.5, 11.7):

- Deduplicate on the envelope `id` (EVT-3's counterpart): delivery is at least once and unordered, and a redelivery after a restore is expected.
- Take the tenant from the envelope, not the payload, and tolerate extra payload fields (additive fields are always allowed).
- Expect no content in any event (EVT-6): ids, counts and reasons only. `DocumentPurged` carries every key set because two consumers read different keys, and arrives once per collection the version was in, only after the erase was verified twice (EVT-5).
- A message that can never succeed is acknowledged with its ids logged; one that cannot be read is dead-lettered; an erase event is never silently drained (EVT-7).

## Schema lifecycle

`api/asyncapi.yaml` is the source of truth; `schemas/events/*.json` is one JSON Schema per type, and `tests/events/test_event_contracts.py` fails when the two differ. They are kept by hand today (CI-4, the generated-with-no-diff gate, is not built). A change is additive unless a field is removed, renamed or changes meaning; that is a MAJOR (`VERSIONING.md`). Consumers are updated before the producer emits a change. Governance follows R&G's (LLD 11.6).

## Threat model

LLD 14 has the controls (SEC-1 to SEC-17). The ones that shape the code:

| Threat | Control |
|---|---|
| One tenant reads or deletes another's data | row-level security forced on every tenant table with a per-transaction setting; every Qdrant filter built only by `corpusscope` with tenant, tender, collection, generation and the shard key; `x-tenant-id` is the only identity read; a missing setting returns zero rows |
| A forged or confused object key | the key must be exactly `tenants/{tenant}/...` after canonicalisation (no `..`, no encoded dots, no empty segment) before any storage call, because the storage role reads across tenants (ISO-8) |
| A hostile document | parsed in a sandbox with memory and time caps, in a child process; document text is untrusted wherever it goes, including OCR output that is indexed and later retrieved (LLD 14.2) |
| A leaked key | one data key per document, in memory for one stream, never logged; one `key_unwrap` audit line per call with no key or token; access denied is not retried; the key service call carries no identity headers |
| Content in telemetry | no content, id or tenant in a metric label; no content in logs, traces or events (SEC-1); the closed label list is a test |
| An erase that did not happen | verify twice before `DocumentPurged`; a durable ledger replayed after a restore; the IAM check before a tenant purge never proceeds on anything but a `404` |
| A dependency outage turning into data loss or a default | a hold, never a quarantine or a default profile; the row is written first and the retry overwrites by id |

## Developer tools

| Command | Purpose |
|---|---|
| `make help` | every target |
| `make setup` / `make stack-up` / `make stack-down` | environment (venv, `.env`, git hooks) and the local stack |
| `make migrate` / `make run` | the schema, then the API process on :8080 (reads `.env`) |
| `make ci` / `make ci-full` | the gates; the second adds the integration tier |
| `make rg-up` / `make rg-down` | R&G's real service on port 28080 against our stack |
| `make engine-snapshot` | regenerate `engine/api_snapshot.json` after bumping `ENGINE_API_VERSION` |
| `make docker-build` / `make trivy` | the image and its CVE gate |

## Documentation assets

| File | Purpose |
|---|---|
| `docs/lld/llm-ingestion-lld.md` | the design, decisions and open questions |
| `docs/contracts-register.md` | every contract with a peer and its owner |
| `docs/build-tracker.md`, `docs/preflight.md` | what is built, what is proven, what blocks each row |
| `docs/open-items/` | the questions waiting on another team, one file per team |
| `api/asyncapi.yaml`, `docs/swagger/openapi.yaml`, `schemas/events/` | the event and REST contracts |
