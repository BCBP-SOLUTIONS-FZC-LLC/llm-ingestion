# Pre-coding checks

**Status:** written before any code. Every fact below was checked by a command on this machine, or is marked *not verified*. Nothing here is committed.
**Purpose:** say, row by row, what can be **built** here and what can be **proven** here, so the percentages we report are honest.

## 1. The honest ceiling

The tracker's "can start now" count (47 Yes rows plus 3 Partly) means **a row can be built**. It does not mean it can be proven. Checking each row's proof column against what exists on this machine:

| Measure | Rows | Of the 76 service rows |
|---|---|---|
| Can be built locally (tests against real containers and Tender's own payload shapes) | 47 Yes + 3 Partly = 50 | 66% (47 Yes alone: 62%) |
| Proof reachable here today (a real local store, or R&G's real service) | **15 Yes + 1 Partly (A3.8, English only) = 16** | **21%** (15 Yes alone: 20%) |
| Built but proof blocked (real Tender, queue, cluster, Temporal, staging, documents, or a push) | 34 (32 Yes + A4.2 + A5.10) | |

Proof is blocked for these reasons: no real Tender or Domain Profile runs anywhere; Platform's queue, topic, S3, key service and cluster are deferred; the workers repository is parked; no real documents are on this machine; the org's required checks need a push, which the owner has not allowed; Go is not installed, so IAM's pull request #84 cannot be built (A6.5).

**Reading the tracker from now on:** a `[l]` in the Built column means *built locally, `make ci` green, not merged*. A `[x]` in Proven counts only where the proof ran on the real thing named in the Proven column.

## 2. Row by row

| Row | What gets built | Class | Why |
|---|---|---|---|
| A0.1 | Repository and `make ci` gates of §18.3 (CI-1 to CI-9) | Build only: proof blocked | Org required checks need a push; no push without the owner |
| A0.2 | Architecture test: `domain` ← `application` ← `infrastructure`/`presentation`; `engine` imports | **Proof reachable here** | The same check, run locally |
| A0.3 | Settings loader: required keys, no defaults outside dev (§16) | Build only: proof blocked | Proof says "on a real cluster"; no cluster (Platform, deferred) |
| A0.4 | Database pools (app and activity roles), PgBouncer mode check, tenant bound per transaction (§1 | **Proof reachable here** | Own real PgBouncer container |
| A0.5 | Row-security probe and ISO-1 to ISO-3, merge-blocking (§18.5) | **Proof reachable here** | Own real Postgres 19 with R&G's real roles (R&G migration 0000) |
| A0.6 | Migration `document_version` with triggers and immutability (§4.3.1, §4.4) | **Proof reachable here** | Own real Postgres 19, schema `ingestion` |
| A0.7 | Migration `chunk` and the view `ingestion.v_chunk_read_v1` (§4.3.2, ID-29) | **Proof reachable here** | Real Postgres with R&G's roles; R&G's own reads need R&G's service (A2.1) |
| A0.8 | Migrations `tenant_registry`, `processed_events` and the outbox tables (§4.3.3) | **Proof reachable here** | Own real Postgres 19 |
| A0.10 | Logging, `llm_ingestion_` metrics and the label rules (§15.2, §15.3) | Build only: proof blocked | Proof says "scraped from a real pod"; no pod |
| A1.2 | Validation of `TenderDocumentVersionReceived` (§7.1.2): contract, tenant key prefix, size and h | Build only: proof blocked | Proof needs a real Tender message; Tender is not run anywhere |
| A1.3 | Row-first write, logical-key checks, duplicates, S-01 (§7.1) | Build only: proof blocked | Proof needs a real handover through a real queue |
| A1.4 | `version_tombstone` and events that arrive before their version (§11.4) | Build only: proof blocked | Proof needs real out-of-order delivery through a real queue |
| A1.5 | `pending_role` and `TenderDocumentClassified` / `RoleCorrected` by `role_version` (§10.2) | Build only: proof blocked | Proof needs real Tender events |
| A1.6 | State machine core: compare-and-set, S-01, S-03, P-1, E-1 (§6.2) | **Proof reachable here** | Own real Postgres 19 (compare-and-set); "none beyond CI" |
| A1.7 | `quarantine` table and `DocumentQuarantined` through the outbox (§7.8, §11.3) | Build only: proof blocked | Proof needs a real queue and Tender |
| A1.9 | Status route I-2 (§5.3) | Build only: proof blocked | Proof needs Tender reading a real status |
| A1.10 | Contract tests: routes and events match `api/asyncapi.yaml` and `docs/swagger/openapi.yaml` (§1 | **Proof reachable here** | Contract test against our own files; "none beyond CI" |
| A2.1 | R&G client for C-I1: resolve or create the collection, `409` and `410` handled (§7.2) | **Proof reachable here** | R&G's real service (rev 2.200, local, unmerged) on a real Postgres; not yet run by us |
| A2.4 | `intake_checks` stage: taxonomy, limits, role (§7.1) | Build only: proof blocked | Proof needs real documents (OQ-29); none on this machine |
| A2.5 | Engine module `ingestion.engine`: `ENGINE_API_VERSION`, snapshot, contract test, `engine-vX.Y.Z | Build only: proof blocked | Proof needs the workers repo pinning a real tag; parked, and tags need a commit |
| A2.6 | Engine control functions EA-1 to EA-4, EA-6: `quarantine_version`, `record_hold`, `release_hold | Build only: proof blocked | Proof says "called through Temporal"; needs the workers repo (parked) |
| A2.7 | Engine `resolve_collection` and `intake_checks` as typed functions (§9.2) | Build only: proof blocked | Proof says "called through Temporal"; needs the workers repo (parked) |
| A2.8 | Holds and the closed hold-reason list (§22.3) | Build only: proof blocked | Proof needs a real stuck version; how to cause one on real R&G is not verified |
| A3.2 | Parser sandbox limits: pages, bytes, ratio, child time and memory (SEC-18), `limit_exceeded` | Build only: proof blocked | Proof says "on a real node"; hostile fixtures we write are allowed for the build |
| A3.4 | Chunk rules CH-1 to CH-10, deterministic ids (§7.4) | Build only: proof blocked | Proof needs real documents (OQ-29) |
| A3.7 | Parse timeout rule decided: 7,200 s times 3 attempts against `workflow.bound_s` | Build only: proof blocked | Proof needs a real long parse; needs real documents and OCR timings |
| A3.8 | Lexical text and configuration: `tsv` filled from the generation's config (OQ-11) | **Proof reachable here, English only** | English only, with R&G's `langconfig` (local, unmerged); Arabic is not built by R&G |
| A4.2 | Embedding profile record (ID-27) and the model-version check | Build only: proof blocked | Real values wait on Platform, the Lead and the Gateway owner; R&G's OQ-128 |
| A4.3 | Store steps 1 to 11, idempotent and safe to repeat (§7.7) | **Proof reachable here** | Real Postgres and Qdrant |
| A4.4 | Qdrant collection create-if-missing, payload indexes, point id with generation (§4.5) | **Proof reachable here** | Real Qdrant |
| A4.5 | Fence, verify (counts) and visibility for a first version (§6.4) | **Proof reachable here** | Real Postgres and Qdrant |
| A4.6 | C-I4 first activation (§7.7 step 10) | **Proof reachable here** | R&G's real service (local, unmerged); not yet run by us |
| A4.7 | `DocumentIndexed` in its own transaction and `indexed_unnotified` (§11.3) | Build only: proof blocked | Proof needs a real queue |
| A4.8 | A fault test per crash row of §7.7; ISO-4, ISO-7, ISO-9 | **Proof reachable here** | Real Postgres and Qdrant; "none beyond CI" |
| A5.1 | Supersession and revival under the advisory lock (§6.4, S-07, S-09) | Build only: proof blocked | Proof says "real wrong-delete revival"; needs real Tender events |
| A5.2 | Hide and restore from `TenderDocumentDeleted` / `Restored` (§6.5) | Build only: proof blocked | Proof needs real Tender events |
| A5.3 | `DocumentVisibilityChanged` outbox row in the same transaction, with `c_i6_intent` until R&G co | Build only: proof blocked | R&G's consumer reads from a real queue |
| A5.4 | Role correction (§10.2) | Build only: proof blocked | Proof needs a real role event |
| A5.5 | Re-index route I-1 and `reindex_request` (§10.1) | Build only: proof blocked | Proof needs Tender calling I-1 for real |
| A5.6 | Routes I-3, I-4, I-5 (placement here is assumed; the LLD names no slice) | Build only: proof blocked | Proof needs Tender's real recovery read |
| A5.7 | Admission control per tenant (ID-23) | Build only: proof blocked | Proof says "under a real burst" through a real queue |
| A5.9 | The four SLIs and eleven alerts as code, `promtool` tests (§15) | Build only: proof blocked | Proof says "fires in staging"; no staging |
| A5.10 | Restore mode `DR_MODE` (ID-24) | Build only: proof blocked | Restore order is not decided (OQ-48); R&G side is local, unmerged |
| A6.1 | Tombstone-first consumers for purge events (§8) | Build only: proof blocked | Proof needs real events through a real queue |
| A6.3 | Tender purge (§8.3) with C-I2 placement and scope tokens | **Proof reachable here** | R&G's real service for placement, real Qdrant for the deletes; not yet run by us |
| A6.5 | IAM I-17 check before the delete (ID-38): `404 TENANT_NOT_FOUND` proceeds; `200` retried once; | Build only: proof blocked | IAM PR #84 is a Go service and Go is not installed; the pinned IAM image predates the admission |
| A6.7 | `DocumentPurged` once per collection (§11.3) | Build only: proof blocked | Event goes to a real queue; R&G's handler reads from it |
| A6.9 | Tenant registry gate: purging and purged tenants refused everywhere (§7.1.3) | Build only: proof blocked | Proof needs real purge events through a real queue |
| A8.2 | Replay suite (INT checks) | Build only: proof blocked | Nightly on a real stack: needs a scheduler and the workers repo (CI-8) |
| A8.4 | Runbooks and operator tooling (§15.6) | Build only: proof blocked | Proof says "used in a drill" |

The sixteen rows marked "Proof reachable" are listed once more in section 6 with their planned commands. **The planned commands do not exist yet.**

## 3. Toolchain (each line checked by a command, 13 December 2026)

| Item | Result | Command |
|---|---|---|
| Docker | 29.7.2, 10 CPUs, 12.5 GB memory | `docker info` |
| Python for the service | 3.15.2 at `~/.local/share/uv/python/cpython-3.15-macos-aarch64-none` (managed by `uv`); R&G requires `>=3.15` (`pyproject.toml` line 9); system Python is 3.14.6 and 3.12.10 | `uv python list`; `.venv/bin/python --version` in R&G's folder |
| `uv` | **Not on PATH.** 0.13.15 installs into a scratch environment with `pip`; the repository's Makefile will call `uv` from PATH and the README will say to install it | `pip install uv` in a throwaway venv |
| Shared libraries | `platform-fastapicommon 0.8.0`, `pgcommon 0.4.1`, `eventcommon 0.6.0` (at the first build; since 16 December 2026 0.9.0, 0.5.0 and 0.7.0, see the LLD 3.3) install from public PyPI on Python 3.15 and import (R&G's `uv.lock` names `https://pypi.org/simple`) | `uv pip install` in a scratch environment, then `import` |
| `make` | GNU Make 3.81 (old; the Makefile must avoid newer features) | `make --version` |
| Go | **Not installed** | `go version` |
| `gh` | Logged in as the owner's GitHub account (not used for any push) | `gh auth status` |

Real container images already pulled and pinned by digest:

| Image | Digest |
|---|---|
| `postgres:19-alpine` | `sha256:5486f5ec5895b1865a92723024e364ed90d09f3def5380251a0523df50608baa` |
| `edoburu/pgbouncer:latest` | `sha256:8638aa563607256d3c7440437534195f1066a92b68015d89ae9d6b935b444a6d` (R&G leaves it unpinned; we pin this digest) |
| `qdrant/qdrant:v1.20.3` | `sha256:688a2aad51c5d5321b475f797ba54d706c712988b80a20d4a56bc70b321f3649` |
| `valkey/valkey:9.2.1-alpine` | `sha256:89a978dab433c98ba6dfcd06cb94a8adb57ccc465306d35e4e03bd3ce5083b66` |

## 4. R&G's stack is running; ours must sit beside it

R&G's session holds these host ports now: 5535, 5536, 6335, 6336, 6381, 8080, 8081, 8082, 4568, 1975, 7233 and 18081 to 18089. Many containers run (Postgres 19, Qdrant, Valkey, floci and its UI, the Agent Router, a model stub, Temporal, and the peer services).

Rules for us:
- **Never stop, restart or reuse R&G's containers.**
- Our own Compose project name is `ingestion-dev`, with only these real services: Postgres 19, PgBouncer, Qdrant, Valkey.
- Our host ports (all checked free): Postgres 25435, PgBouncer 25536, Qdrant 26335 and 26336, Valkey 26381. Re-check with `lsof` at start-up.
- `floci`, the model stub and the nginx mesh stand-in are **not used** (owner's no-fakes rule).
- R&G's service runs from **a clone of the local branch `fix/rp-retest-batch-1` at 7fbd2fc, in the scratchpad, with its own virtual environment**, never from R&G's own folder (R&G asked that its repository not be edited; running it there writes caches). **Verified (13 December 2026):** from a clone at `7fbd2fc` in the scratchpad with its own venv, R&G's migrations apply to our Postgres (corpus ledger `9`, generation ledger `8`), and its API starts on port 28080 without `floci`, Temporal or queues (events off, Temporal unset), answering `/ready` `200`. `scripts/rg_service.sh` starts and stops it (`make rg-up`, `make rg-down`). **Never run `make run` in R&G's repository:** its target kills whatever listens on its port. R&G's `/api/v1/internal/collections/resolve` answers `401 x-tenant-id is required` without identity headers, so those routes need the headers its auth reads (to be read when A2.1 is built).
- Migration order on our Postgres: R&G's corpus migrations first (they create the roles `rag_app`, `rag_activity`, `rag_owner`, in `migrations/corpus/0000_roles.up.sql`), then ours.

## 5. Rules for the code and the tests

1. **No fakes.** Pure domain logic has plain unit tests. Every repository and store is tested against the real container. Calls to R&G go to R&G's real service. No in-memory stand-in for a store or a peer behind a port. If a test needs `floci`, the model stub, or a Tender stub we wrote ourselves, the row stops and waits for the owner.
2. **Vendored code.** `corpusscope` and `langconfig` are copied in from R&G commit 7fbd2fc (unmerged), with a `VENDORED.md` giving the source and commit. No path dependency on a sibling folder.
3. **Where code goes.** New top-level paths only (`src/`, `tests/`, `migrations/`, `pyproject.toml`, `Makefile`), so a later commit can separate code from documents.
4. **Evidence.** A row is ticked in the tracker in the same turn as the command that proves it, with the command and its result line.
5. **If code shows the LLD is wrong,** the LLD is fixed in the same turn.
6. **Nothing is committed or pushed** without the owner's word.
7. **Stop and surface** if: a row's proof needs something not available; an LLD contract contradicts R&G's code; a decision only the owner can make comes up (for example allowing `floci`).

## 6. Rows with proof reachable here, and their planned commands

All planned; none exists yet.

| Row | Planned command |
|---|---|
| A0.2 | `make arch` (an import that breaks a rule fails it) |
| A0.4 | `make test-pools` against the PgBouncer container |
| A0.5 | `make test-isolation` (ISO-1 to ISO-3) against Postgres with R&G's roles |
| A0.6, A0.8 | `make migrate-up`, `make migrate-down`, `make test-migrations` |
| A0.7 | `make test-view`: the view has 18 columns, is `security_invoker`, and `rag_app` and `rag_activity` can read it |
| A1.6 | `make test-state` against Postgres |
| A1.10 | `make test-contract` against `api/asyncapi.yaml`, `docs/swagger/openapi.yaml` and `schemas/events/` |
| A2.1 | `make test-rg-client` against R&G's service |
| A3.8 | `make test-lexical` (English) through R&G's real lexical search |
| A4.3, A4.4, A4.5, A4.8 | `make test-store` against Postgres and Qdrant |
| A4.6 | `make test-rg-activate` against R&G's service |
| A6.3 | `make test-tender-purge` against R&G's service and Qdrant |

## 7. Not verified

- That R&G's C-I1, C-I2 and C-I4 answer correctly on our database (the service starts and is ready; the routes are not yet called).
- That our PgBouncer authenticates all four login roles: **verified** (`ing_app_login`, `ing_activity_login`, `rag_app_login`, `rag_activity_login` each returned `current_user` through port 25536).
- How to cause a real stuck version on R&G's service for A2.8.
- That `edoburu/pgbouncer` works in transaction mode with our two roles: **verified** by the A0.4 tests (real bouncer, `pool_mode = transaction` in its config).
- The size of A0.1: R&G's Makefile and workflows were read on 16 December 2026. The gates that apply here and exist: CI-1, CI-2, CI-3, CI-5, CI-6, part of CI-7. The gates that do not: R&G's route, error-contract, migration, rules, DBML and swagger checks have no counterpart here. Still open: CI-4 (generated contract files), CI-8 (workers repository) and CI-9 (licence policy). See the evidence row in `docs/build-tracker.md` section 6.
