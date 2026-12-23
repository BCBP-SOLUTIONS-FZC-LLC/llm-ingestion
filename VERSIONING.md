# Versioning and releases

This repository is a **deployed Python (FastAPI) microservice**, not a library other services `pip install`. The `ingestion` package is internal to this process, with **one exception**: `ingestion.engine`, the versioned API the Ingestion workers import (LLD 9.2). The workers live in their own repository (`llm-ingestion-workers`, parked) and pin this repository's engine by git tag.

This document follows the layout of [`llm-retrieval-generation/VERSIONING.md`](https://github.com/BCBP-SOLUTIONS-FZC-LLC/llm-retrieval-generation/blob/main/VERSIONING.md): the same SemVer, image-tag and maintainer-process sections, with this service's contract.

## Semantic versioning (SemVer)

We use [SemVer 2.0.0](https://semver.org/): `MAJOR.MINOR.PATCH` (e.g. `v1.2.3`).

| Bump | When you change | Examples |
|------|-----------------|----------|
| **MAJOR** | Breaking change in the runtime contract (below) | Removing or renaming a route (an `I-` ID), a published event `type` or a payload field name, a quarantine or hold reason, a required setting; moving `ENGINE_API_VERSION` in a way the workers must follow; renaming a column of `ingestion.v_chunk_read_v1` |
| **MINOR** | New backward-compatible capability | A new route (a new ID, never a reused one), a new optional payload field (additive fields are always allowed), a new event type, a new setting with a default, a new quarantine reason |
| **PATCH** | Backward-compatible fix | Bug fix, performance improvement, dependency bump with no observable behaviour change, documentation-only correction |

### What counts as the runtime contract

This service has no package for another service to import (apart from the engine), so its public API is the wire and deployment contract every caller and operator depends on.

| In scope (SemVer applies) | Out of scope (may change without MAJOR) |
|---------------------------|------------------------------------------|
| The internal routes: `POST /internal/reindex/{document_version_id}` (I-1) and `GET /api/v1/internal/documents/{id}`, `/documents`, `/collections/{id}/status`, `/quarantine` (I-2 to I-5). I-6 to I-8 (promotion) are out of launch and not built | `GET /docs`, `/openapi.json`: documentation surfaces, not contracts |
| The 6 published event types and their payload fields, and the 9 consumed event types and the fields read (`schemas/events/`, `api/asyncapi.yaml`, `docs/contracts-register.md`). Additive fields are always allowed | The order of keys in a payload; log wording |
| The error codes (`VERSION_NOT_QUARANTINED`, `REINDEX_IN_PROGRESS`, `DOCUMENT_DELETED`, and the platform problem types) and their HTTP statuses; the quarantine reasons (LLD 22.2) and hold reasons (LLD 22.3), because Tender reads the reason | Internal exception class names |
| Required settings **names and meaning** (`ingestion.infrastructure.config.REQUIRED_OUTSIDE_LOCAL`; `OPENBAO_ADDR` replaced `KEY_SERVICE_BASE_URL` on 22 December 2026, before any release) | Defaults of settings that are a design default (timeouts, attempts) |
| The database schema as R&G sees it: the read view `ingestion.v_chunk_read_v1` (18 columns, LLD 4.3.2) and the roles' grants | Tables R&G does not read |
| The Qdrant point id function and payload keys that R&G's search filters on | Index tuning |
| Prometheus metric **names** (`llm_ingestion_*`) and the closed label list (LLD 15.3): dashboards and alerts key off them | Metric help strings |
| `ENGINE_API_VERSION` (`src/ingestion/engine/__init__.py`, currently `0.4.0`, not yet tagged) and the functions and models in `engine/api_snapshot.json` | Anything not exported from `ingestion.engine` |
| `GET /health`, `/live`, `/ready`, `/metrics`: existence and meaning (served by the platform app) | |

### Engine version

`ENGINE_API_VERSION` has its own rule. `tests/unit/test_engine_contract.py` compares the engine's public functions and models with `engine/api_snapshot.json` and fails when they differ without a bump. A breaking change moves the version and needs a matching bump in `llm-ingestion-workers`, which has the same owner (LLD 9.2).

**What does not move it:** the engine's shape (functions, models, errors in the snapshot) is the engine's version; the Python range and the library pins are not part of it. Widening `requires-python` from `>=3.15` to `>=3.14` (22 December 2026) breaks no importer: a workers build on 3.15 still installs. It does force follow-ups in the workers repository, because the engine now needs `platform-fastapicommon>=0.10.0,<0.11` and the workers pin `<0.10`, and the workers' Dockerfile keeps the same base image as this one (Ingestion Workers LLD 3.5). Engine 0.4.0 is not tagged, so both changes are part of the unreleased 0.4.0 and no new engine version was made (the snapshot test passes unchanged). The same holds for `J8Result.registry_disagrees` (23 December 2026): a field appended with a default to a model of the untagged 0.4.0, the snapshot regenerated, the version unchanged.

## Supported releases

| Version | Status | Image tag | Notes |
|---------|--------|-----------|-------|
| *(none tagged)* | **Unreleased** | none | [CHANGELOG.md](CHANGELOG.md) lives entirely under `Unreleased`. `pyproject.toml`'s `version` is `0.1.0`: bump it in step with the first Git tag; it is not a published release. No live deployment exists |
| `< v0.1.0` | none | none | No tagged Git releases |

**This service is not safe to release yet**, even with a green `make ci`. From [`docs/build-tracker.md`](docs/build-tracker.md):

- The API process boots (`uvicorn --factory ingestion.presentation.serve:build_app`), but the queue consumers and the outbox relay of LLD 17.2 are not built (they need the queue, which Platform provides), and `/ready` has no queue probe.
- Nothing runs against a real S3, queue, topic or key service. Platform provides them and has not been bought yet.
- The parse, chunk-from-real-documents and OCR stages are not built or measured on real documents.

Resolve or consciously accept each before a tag is cut, not by working around them here.

This service has no support-window policy yet. Once a `v1.0.0` ships to a real environment, this section will say how long a superseded major line gets security-only fixes.

## Consume a release

This service is **not** consumed via `pip install`. It is consumed as a **container image** on the mesh: Tender and R&G call the internal routes, and everything else arrives as events on the queues. Other services depend on the HTTP and event contracts above, never on this repository's code (the workers' dependency on `ingestion.engine` is the one exception).

### Pull and verify the image

**Not published, and no workflow here publishes it.** The CI in this repository builds and scans the image but does not push it, and there is no release workflow. See "Planned" below.

### Image tag scheme

When a release workflow exists, the intended scheme is the one the sibling services use:

| Tag pattern | Produced for | Example (from `v1.2.3`) |
|-------------|--------------|--------------------------|
| `vMAJOR.MINOR.PATCH` | Every release | `v1.2.3` |
| `vMAJOR.MINOR` | Every release | `v1.2` |
| `vMAJOR` | Every release | `v1` |
| `latest` | Stable releases only (no pre-release suffix) | `latest` |

Pin production by a release tag or digest, never by `latest` or an untagged `main` build.

### Run and migrate

There is no chart yet (`deploy/helm` waits on Platform: tracker row A0.11). The deployment shape in the LLD (17.1 to 17.2) is:

1. **Migrations** from a one-shot Job (not every replica), before the new image takes traffic: `--entrypoint python ... -m ingestion.infrastructure.migrate` with `MIGRATION_DATABASE_URL` set to a DDL-privileged role connecting **directly** to Postgres, never through PgBouncer. R&G's corpus migrations (which create the shared roles) must have run first (LLD 4.7). This is the one entrypoint the image has today, and it was run against the real stack.
2. **The service process** (the image's default entrypoint): `uvicorn --factory ingestion.presentation.serve:build_app` on port 8080. This is the API only; the queue consumers and the outbox relay that LLD 17.2 puts in the same process are not built. Application DSNs go through PgBouncer in transaction mode with `PG_BOUNCER_MODE=true`; start-up refuses any other value, and outside a local environment refuses a missing required address. `/live` and `/health` report the process; `/ready` probes the database (a write transaction), Qdrant and the key service when their addresses are set, and answers 503 otherwise.
3. **Sweeps** as CronJobs from the same image (LLD 17.7): not built yet.

The Ingestion workers run in their own deployment from their own image (LLD 9, D-2).

## Maintainer release process

**Not in place yet.** What exists is the PR pipeline: `ci.yml` runs `validate-test`, `validate-quality`, `validate-dependencies`, `build-image`, `trivy` and `smoke` (a real boot), and `changelog-check.yml` fails a PR that changes `src/`, `migrations/` or `schemas/` without `CHANGELOG.md`. None of them has run on GitHub: nothing is pushed.

When the release workflow is added, the process is intended to be:

1. **Merge** all changes for the release to `main`. Confirm the blockers in "Supported releases" are resolved or accepted.
2. **Update `CHANGELOG.md`:** move `Unreleased` entries into a new `## [X.Y.Z] - YYYY-MM-DD` section.
3. **Bump `pyproject.toml`'s `version`** to `X.Y.Z` and refresh the lockfile: `uv lock && make lock-check`.
4. **Run `make ci-full` locally** (it needs the real stack, R&G's checkout and Tender's test object) before tagging.
5. **Create and push an annotated tag:** `git tag -a v0.1.0 -m "v0.1.0"` then `git push origin v0.1.0`.
6. **The pipeline** re-runs the gates at the tagged commit, builds and scans the image, and publishes it. LLD 17.5 and 18.9 put staging on an `rc-*` tag and production on a `v*` tag with manual approval and a 10 percent canary; those stages are Platform's (tracker A8.3).
7. **Notify consumers:** Tender, R&G, IAM and the workers' owner, with upgrade notes for a MINOR or MAJOR. Coordinate anything that touches a published event `type`, a route ID, a consumed event's fields or the read view.

### Pre-release tags (optional)

| Tag pattern | Meaning |
|-------------|---------|
| `v1.1.0-rc.1` | Release candidate; not for production unless approved |
| `v1.1.0-beta.1` | Early integration testing |

Neither should ever produce a `latest` tag.

## Compatibility matrix

| llm-ingestion | Python (`pyproject.toml`) | Shared platform libraries (`uv.lock`) | PostgreSQL | Qdrant |
|---|---|---|---|---|
| Unreleased (`main`) | `>=3.14` (ruff and mypy target 3.14; the image runs 3.14.11) | `platform-fastapicommon` 0.10.0, `platform-encryption` 0.2.1, `pgcommon` 0.5.0, `eventcommon` 0.7.0 (constraints `>=0.10.0,<0.11`, `>=0.2.1,<0.3`, `>=0.5,<0.6`, `>=0.7,<0.8`) | 19 (the compose stack runs `postgres:19-alpine`; whether RDS offers it is not verified, LLD 3.3) | server `v1.20.3` in compose; client `qdrant-client` 1.20.1 locked |

Other pinned tooling: `uv` 0.13.12 in the image and 0.13.6 in CI. The vendored `corpusscope` and `langconfig` come from `llm-retrieval-generation` (`src/VENDORED.md`). None of the platform libraries is re-exported: a consumer of this service never needs them.

## Planned (not yet in place)

| Item | What it will do | Status |
|------|-----------------|--------|
| Queue consumers, outbox relay and a queue probe in `/ready` | The rest of LLD 17.2's process role, in the same process as the API | Planned, waits on the queue (Platform) |
| Release workflow | Tag-triggered validate, build and scan, push, SBOM, sign. Modelled on `llm-retrieval-generation`'s `release.yml` | Planned; the pipeline is Platform's (LLD 17.5, tracker A8.3) |
| Image push from `ci.yml` on `main` | Publish git-SHA and branch tags | Planned, same dependency |
| Helm chart, IRSA policy, Grafana board | Deploy the service, the migration Job and the sweep CronJobs | Planned, waits on Platform (the chart is A0.11) |
| Licence check on the lockfile (CI-9) | No AGPL or restricted-weight parse dependency without Legal's written clearance | Planned, waits on the Lead and Legal |
| Generated contract files (CI-4) | Regenerate OpenAPI, AsyncAPI and the event schemas from code with no diff | Planned (today they are kept by hand and compared by `tests/events/test_event_contracts.py`) |
| Replay suite (CI-8) | Recorded workflow histories replay without a non-determinism error | Planned, waits on the workers repository |
| Engine distribution to `llm-ingestion-workers` | The workers pin this repository's wheel by git tag | Planned, the workers repository is parked |
| Support-window policy | How long a superseded major line gets security-only fixes | Planned, after the first `v1.0.0` |

**Done today:** the API process (boots on the real stack), the SemVer rules, `CHANGELOG.md`, `changelog-check.yml`, the 95 percent coverage gate over unit and integration (`make cover-check`) and the unit-tier floor, `uv.lock` with `make lock-check`, the engine contract test and the image (build, scan, migration entrypoint).

## Related files

| File | Purpose |
|------|---------|
| [CHANGELOG.md](./CHANGELOG.md) | History per version; currently entirely `Unreleased` |
| [docs/lld/llm-ingestion-lld.md](./docs/lld/llm-ingestion-lld.md) | The runtime contract in full: §5 routes, §11 events, §16 configuration, §22 error taxonomy |
| [docs/contracts-register.md](./docs/contracts-register.md) | Every contract with a peer, and who owns each side |
| [docs/build-tracker.md](./docs/build-tracker.md) | Build status and the evidence for each tick |
| [api/asyncapi.yaml](./api/asyncapi.yaml) / [docs/swagger/openapi.yaml](./docs/swagger/openapi.yaml) | The event and REST contracts |
| [schemas/events/](./schemas/events/) | JSON Schemas of the published and consumed events |
| [.github/workflows/ci.yml](./.github/workflows/ci.yml) | The PR pipeline |
| [pyproject.toml](./pyproject.toml) / [uv.lock](./uv.lock) | Project version, dependency constraints and the lockfile; not a consumable package |
