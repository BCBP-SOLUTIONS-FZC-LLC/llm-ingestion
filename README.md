# llm-ingestion

The Ingestion Service of the LLM subsystem: **the only component that turns a tenant's uploaded tender documents into indexed, searchable chunks**, and the only one that erases them. It consumes Tender's handover events, reads the encrypted file from object storage, decrypts it with a key the platform key service unwraps, parses it, chunks it, embeds the chunks through the Model Gateway, and indexes them in Postgres and Qdrant, where Retrieval & Generation (R&G) finds them. It also hides, restores and erases what it holds when Tender or IAM says so. There is no upload route.

**Repository:** `github.com/BCBP-SOLUTIONS-FZC-LLC/llm-ingestion`
**Stack:** Python 3.14 · FastAPI · `pgcommon` · `eventcommon` · `platform-fastapicommon` (all logs, metrics and traces; DEP-8) · Postgres 19 behind PgBouncer · Qdrant · OpenBao (the key service)
**Design:** the LLD, [`docs/lld/llm-ingestion-lld.md`](docs/lld/llm-ingestion-lld.md); where the LLD and the LLM HLD disagree, the HLD is authoritative. Build status and the evidence for each tick: [`docs/build-tracker.md`](docs/build-tracker.md).

> **Status: pre-release (`v0.x`), never deployed.** The API process boots and answers `/ready` against the real local stack, and the intake, store, erase and engine paths run on real Postgres, Qdrant, R&G, IAM's image and OpenBao. The queue consumers and the outbox relay are not built (they need Platform's queue), parse and OCR are not built, and S3, the queue, the topic, the cluster and the release pipeline are Platform's and not provided yet. Read the tracker before assuming a stage exists. See [`VERSIONING.md`](VERSIONING.md).

---

## Mental model

| This service owns | It does NOT own |
|---|---|
| `document_version`, `chunk` (hash-partitioned by tenant), `quarantine`, `reindex_request`, `version_tombstone`, `pending_role`, `c_i6_intent`, `erasure_ledger`, `tenant_registry` in schema `ingestion` of `llm_corpus` | Upload, archive expansion, source storage and the file's encryption (Tender) |
| The `ingestion.v_chunk_read_v1` read view R&G's lexical search reads | Collections, grants, retention policy, index-generation rows (R&G): we hold `collection_id` as a plain uuid and ask R&G through C-I1 |
| The vectors in Qdrant (we are the sole writer; every filter is built by the vendored `corpusscope`) | Retrieval, generation, verification (R&G) |
| The document-version state machine, supersession, hide and restore, role correction, re-index | Document role classification and the taxonomy (Tender and Domain Profile) |
| Erasure: one version, a whole tender, a whole tenant; the erasure ledger | Model serving, routing, residency and quota (Model Gateway, Platform) |
| The six `Document*` events it publishes, through the transactional outbox | The key material (Platform's key service); we unwrap one data key per document and never log it |

Every request carries identity as `x-*` headers injected by the gateway after authentication; the service trusts nothing else. Tenant isolation is enforced by Postgres row-level security (`FORCE ROW LEVEL SECURITY` on every tenant table, on a per-transaction setting) and by the compound Qdrant filter built only by `corpusscope`.

---

## Why this service exists

- **One writer for the corpus.** Documents become chunks in exactly one place, in a fixed order across two stores (Postgres rows first, then Qdrant points, then the commit), so a crash leaves a state the retry repairs.
- **Quarantine, not silence.** A document that cannot be indexed is kept with a closed reason Tender reads, and retried on request; a dependency that is down is a hold, never a quarantine.
- **Erasure that holds.** Purge removes every row, point and object we hold for a version, tender or tenant, verifies it, writes a durable ledger entry, and only then says so. A restored backup replays the ledger before taking traffic.
- **Fail closed.** No tenant, no row. A dependency that cannot answer is a specific error, never a default profile or a skipped check.

---

## API overview

The routes are internal, called in-mesh by Tender and R&G (LLD 5.2). All carry `require_tenant`; the app refuses to start with a route that does not.

| ID | Method and path | Caller | Purpose |
|---|---|---|---|
| I-1 | `POST /internal/reindex/{document_version_id}` | Tender | Retry a quarantined version (`202`) |
| I-2 | `GET /api/v1/internal/documents/{document_version_id}` | Tender, R&G | One version's status |
| I-3 | `GET /api/v1/internal/documents?state=&updated_after=&cursor=&limit=` | Tender | Versions by state |
| I-4 | `GET /api/v1/internal/collections/{collection_id}/status` | Tender, R&G | Counts by state for one collection |
| I-5 | `GET /api/v1/internal/quarantine?collection_id=&cursor=&limit=` | Tender | Quarantined versions with reasons |

I-6 to I-8 (promotion) are out of launch and not built. `GET /health`, `/live`, `/ready` and `/metrics` are the platform library's; `/ready` probes the database (a write transaction), Qdrant and the key service when their addresses are set, and answers `503` otherwise. The contract is [`docs/swagger/openapi.yaml`](docs/swagger/openapi.yaml). Errors are RFC 9457 problems with upper-snake codes (`VERSION_NOT_QUARANTINED`, `REINDEX_IN_PROGRESS`, `DOCUMENT_DELETED`, and the platform's).

---

## Architecture

One image, one process role, layered as in R&G: `domain` ← `application` ← `infrastructure` / `presentation`, plus `engine` (the versioned API the Ingestion workers import) and the vendored `corpusscope` and `langconfig`. See [`ARCHITECTURE.md`](ARCHITECTURE.md) for the flows, the data model and the failure domains.

### Dependency rules (enforced by `tests/architecture/test_dependency_rules.py`)

`domain` imports the standard library only; `application` adds `fastapicommon.logging`; no `qdrant_client` outside `infrastructure/qdrant` and `corpusscope` (DEP-1); HTTP clients only in `infrastructure` (DEP-2); no database driver anywhere (DEP-4, pgcommon only); `engine` is imported by nothing in this service (DEP-6); logs, metrics and traces through `fastapicommon` only (DEP-8); events, the outbox and the dedup ledger through `eventcommon` only (DEP-9).

### Storage and messaging

| Store | Use |
|---|---|
| Postgres `llm_corpus`, schema `ingestion` | the rows above, behind PgBouncer in transaction mode; migrations run as a pre-deploy Job |
| Qdrant | the vectors; we create and configure the physical collections R&G names |
| S3 | the encrypted source object (read-only); parse intermediates and the erasure ledger (Platform provisions; not built here) |
| OpenBao (transit) | the key service: one decrypt-only unwrap per document, through Platform's `platform-encryption` library (public PyPI, no private credential) |
| Queue `tender-llm-ingestion-q` on `tender.events`; topic `llm.document.events` | in and out (the consumer loop and relay are not built) |

### Database roles

`ing_owner` owns every object and never logs in; `ing_app` (the API and the consumers) and `ing_activity` (the engine's activities) have no `BYPASSRLS`; `ing_app_login` and `ing_activity_login` are the logins, with `search_path = ingestion` at role level. R&G's own roles read the view. R&G's migrations run first.

### Shared library dependencies

`platform-fastapicommon>=0.10.0,<0.11`, `platform-encryption>=0.2.1,<0.3`, `pgcommon[fastapi,structlog]>=0.5.0,<0.6`, `eventcommon>=0.7.0,<0.8`, from public PyPI; see the compatibility matrix in [`VERSIONING.md`](VERSIONING.md).

---

## Integrating with other services

| Peer | What we do with it |
|---|---|
| **Tender** | consume its eight events on `tender-llm-ingestion-q`; publish `Document*` events it reads; it calls I-1 to I-5 |
| **R&G** | C-I1 (resolve or create a collection, with the `TENANT_WIDE` sentinel for tenant-level documents), C-I2, C-I4, C-I6; it reads our view and consumes `DocumentPurged` and `DocumentVisibilityChanged` |
| **IAM** | consume `TenantMembershipsPurged`; call I-17 before a tenant purge (`ingestion-system`, admitted by IAM PR #84) |
| **Model Gateway** | `POST /v1/embeddings` with `x-tenant-id` and `x-payer` (Commercial CD-40) |
| **Domain Profile Service** | the role taxonomy and the pinned profile (not built; the service is not provided yet) |
| **Platform** | the key service, S3, queues, the cluster; the open questions are in [`docs/open-items/platform.md`](docs/open-items/platform.md) |

### Events

Nine consumed (eight Tender, one IAM) and six published; the JSON Schemas are in `schemas/events/` and `api/asyncapi.yaml` describes them. Every consumed event is deduplicated through `eventcommon.inbox.Store.process`. Peer contracts and who owns each side: [`docs/contracts-register.md`](docs/contracts-register.md).

---

## Local development

### Prerequisites

Python 3.14, Docker, `make`. `uv` is installed into `.venv` by `make setup` if it is missing. The integration tier (and so `make ci-full`) also needs: R&G's checkout (`RG_DIR`) with its service running on :28080 (`make rg-up`); R&G's Model Gateway on :1975 with real local models (`make gateway-up-ollama` in R&G; override with `GATEWAY_BASE_URL`); IAM's real org-membership service on :28181 from our own compose (`make iam-up`, profile `iam`; `IAM_PEER_URL`; its images are private on GHCR, so `docker login ghcr.io` once); a checkout of IAM's repository for one contract test (`IAM_REPO_DIR`, default `~/Xpert-PMS/IAM/iam-org-membership`); and Tender's unzipped `ingestion-test-object` (`TENDER_TEST_OBJECT_DIR`, default `.cache/ingestion-test-object`). `make rg-checkout` exports R&G's pinned commit into `.cache/` (`RG_DIR` default), and `make test-prereqs` lists anything still missing, with the command that fixes it, before `make test-ci` starts anything.

### Setup

```bash
make setup        # .venv + uv sync --locked, .env from .env-example, the git hooks
make stack-up     # Postgres 19, PgBouncer, Valkey, OpenBao, Qdrant (compose project `ingestion-dev`)
make migrate      # the schema (the local stack's init script creates R&G's roles; on a shared database R&G's migrations run first)
make run          # the API process on :8080
```

### Common commands

`make help` lists every target. The ones you will use: `make ci` (lock, format, lint, types, row-security grep, unit and architecture tests, build), `make test`, `make arch`, `make test-integration RG_DIR=... TENDER_TEST_OBJECT_DIR=...`, `make ci-full` (everything, with the 95 percent coverage gate), `make docker-build`, `make trivy`, `make stack-down`.

### Local ports

| Service | Port |
|---|---|
| Postgres | 25435 |
| PgBouncer | 25536 |
| Valkey | 26381 |
| Qdrant | 26335 (REST), 26336 (gRPC) |
| OpenBao | 28200 |
| The API (`make run`) | 8080 |
| R&G's service (`make rg-up`, from `RG_DIR`) | 28080 |

Every host port is configurable (`ING_<NAME>_PORT`), so the stack runs beside R&G's.

### Calling the API locally

```bash
curl -s localhost:8080/ready
curl -s -H "x-tenant-id: $(uuidgen)" localhost:8080/api/v1/internal/documents/$(uuidgen)   # 404, as that tenant
```

---

## Testing

Two tiers (see [`CONTRIBUTING.md`](CONTRIBUTING.md)): the unit, api, events and architecture tests need no Docker (`make test`); the rest (`integration`, `repository`, `isolation`, `e2e`, `peers`, `realmodel`) run against the real stack (`make test-integration`, or one folder: `make test-e2e`, `make test-peers`, `make test-realmodel`). No fakes: a test proves a behaviour against the real thing, or against a stub the peer's own team supplies and the tracker records.

### Coverage

`make cover-check` runs both tiers in one coverage run and enforces **95 percent** (98.36 percent measured on 16 December 2026, on a machine with every prerequisite above). **GitHub enforces 95 percent too, on a smaller set** (`make cover-stack`, 97.87 percent measured on 23 December 2026): its job runs the unit, integration and e2e tests on the compose stack and R&G's pinned service, and leaves out the peer tests that need IAM's image, Tender's test key or the Gateway's embedding model (five files in `tests/peers`, and `tests/realmodel`). Those add the last few points: the separate job `Validate / Peers` runs everything at the 95 percent gate once its prerequisites are supplied, and `make cover-check` does on a developer machine. `make ci-full` includes the 95 percent gate over everything.

---

## Environment variables

Each setting's variable is its key in upper snake case (`src/ingestion/infrastructure/config.py`, LLD 16). `make setup` copies [`.env-example`](.env-example) to `.env`. Outside a local, dev or test environment every address has no default and the service refuses to start naming all that are missing.

| Variable | Meaning |
|---|---|
| `APP_ENV` | `local`, `dev` or `test` relax the address requirement; anything else (or unset) does not |
| `DATABASE_URL` | the application DSN, through PgBouncer |
| `MIGRATION_DATABASE_URL` | the migration Job's DSN: direct to Postgres, read by `pgcommon.migration_dsn_from_env_strict` |
| `PG_BOUNCER_MODE` | must be exactly `true`; start-up refuses anything else and runs the tenant-binding probe |
| `QDRANT_URL`, `OPENBAO_ADDR`, `RG_BASE_URL`, `GATEWAY_BASE_URL`, `DOMAIN_PROFILE_BASE_URL`, `S3_BUCKET`, `LEDGER_BUCKET`, `VALKEY_URL`, `TENDER_QUEUE_URL`, `IAM_PURGE_QUEUE_URL`, `TEMPORAL_NAMESPACE` | addresses; required outside local |
| `WORKER_ROLE` | `ingest` or `erase`, set only on an Ingestion Workers pod: a worker is not asked for `TENDER_QUEUE_URL`, `IAM_PURGE_QUEUE_URL` or `MIGRATION_DATABASE_URL`, and an erase pod not for `OPENBAO_ADDR`; unset is the API process |
| `IAM_BASE_URL` | IAM's address for the I-17 check before a tenant erase (engine `erase_should_proceed`); optional, and unset means a tenant erase refuses |
| `SOURCE_BUCKET`, `S3_ENDPOINT_URL`, `AWS_REGION`, `TEMPORAL_ADDRESS`, `TEMPORAL_TLS_CERT_PATH`, `TEMPORAL_TLS_KEY_PATH`, `ACTIVITY_DATABASE_URL`, `DOCUMENT_EVENTS_TOPIC_ARN`, `GLUE_REGISTRY_NAME`, `TENANT_PURGE_SOAK_DAYS`, `HOLD_LIVENESS_BOUND_S`, `CANCEL_ACK_TIMEOUT_S`, `SWEEP_J2_INTERVAL_S`, `LEDGER_LOCK_MODE`, `LEDGER_RETENTION_DAYS`, `S3_TIMEOUT_S` | optional (LLD 16). An emulator's address (`S3_ENDPOINT_URL`, `AWS_ENDPOINT_URL*`) is refused unless `APP_ENV` is local, dev or test. The queue consumers start for a queue URL that is set and need `TEMPORAL_ADDRESS`, `ACTIVITY_DATABASE_URL` and `QDRANT_URL`; the relay starts for `DOCUMENT_EVENTS_TOPIC_ARN` and not under `DR_MODE` |
| `EMBED_BATCH_SIZE` | no default: no batch limit is stated (OQ-129); required to embed |
| `PG_*` | `pgcommon`'s own tuning (`PG_STATEMENT_TIMEOUT`, `PG_LOCK_TIMEOUT`, ...), validated by the library |

---

## Security

Row-level security on every tenant table; a session-wide tenant setting is refused by `make rls-check`. Documents are untrusted input, parsed in a sandbox with memory and time limits. The data key lives in memory for one stream and is never logged; each unwrap writes one `key_unwrap` audit line without a key or token. Platform's identity and policy for the key service are not tested here. Reporting: [`.github/SECURITY.md`](.github/SECURITY.md).

## Observability

Logs, metrics and traces go through `fastapicommon` only. Metrics are `llm_ingestion_<metric>` with labels from a closed list (never a tenant, tender, document or version id), and one `/metrics` scrape carries the library's `platform_http_*` and `pgcommon`'s `platform_db_*`. Alerts and runbooks are not built yet (tracker A5.9, A8.4).

## Deployment

Not deployed. The image is built and scanned in CI but not pushed; there is no chart yet (it waits on Platform). Migrations run as a pre-deploy Job from the same image with `--entrypoint python`. See [`VERSIONING.md`](VERSIONING.md) and [`deploy/README.md`](deploy/README.md).

## CI

`.github/workflows/ci.yml` runs `validate-test`, `validate-quality`, `validate-dependencies`, `build-image`, `trivy` and `smoke` (a real boot of the migration Job and the API) on pull requests and pushes. The organisation ruleset on `main` requires six of those checks and a code-owner approval. Nothing in `.github/` has run on GitHub yet. Details: [`CONTRIBUTING.md`](CONTRIBUTING.md).

## Docker

```bash
make docker-build     # llm-ingestion:dev (digest-pinned bases, non-root uid 10001)
make trivy            # the CI CVE gate, locally
make pin-base-images  # refresh the base image digests and .docker-digests
```

The default entrypoint is the API process (`uvicorn --factory ingestion.presentation.serve:build_app`, port 8080). The migration Job: `docker run --entrypoint python ... -m ingestion.infrastructure.migrate`.

---

## Cross-service dependencies

Open questions waiting on another team, one file per team, are in [`docs/open-items/`](docs/open-items/): Tender, R&G, IAM, Platform, Domain Profile, Gateway, Commercial, Security, Legal, the Lead and the Technical Lead.

## Out of scope

Upload, source storage and the file's encryption (Tender); collections and retrieval (R&G); model serving (Gateway); translation (ownership open); legacy `.doc`, `.xls` and `.ppt`; near-duplicate matching; paid parsing SDKs; promotion to a restricted corpus (out of launch). The full list is LLD 2.2.

## Contributing

See [`CONTRIBUTING.md`](CONTRIBUTING.md) and [`ARCHITECTURE.md`](ARCHITECTURE.md). Changes are recorded in [`CHANGELOG.md`](CHANGELOG.md). What each build row can and cannot prove today: [`docs/preflight.md`](docs/preflight.md). Code copied from R&G: [`src/VENDORED.md`](src/VENDORED.md).

## License / ownership

Private to BCBP Solutions FZC LLC. Owned by the LLM team (the `llm` GitHub team).
