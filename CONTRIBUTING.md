# Contributing

This is an internal LLM-subsystem microservice for the XpertPMS platform. This guide covers development setup, how to extend the service, test requirements, and the PR process. The design lives in [`docs/lld/llm-ingestion-lld.md`](docs/lld/llm-ingestion-lld.md); the build status and the evidence for each row live in [`docs/build-tracker.md`](docs/build-tracker.md).

## Prerequisites

- Python 3.14+ (matches `requires-python`; ruff and mypy target 3.14; `.python-version` is `3.14`; the image runs 3.14.11 and CI the latest 3.14 patch). Every locked dependency has a wheel for 3.14, so no C toolchain is needed. R&G still requires 3.15: `make rg-checkout` builds R&G's own venv on 3.15 (uv ignores our `.python-version` for a project that requires 3.15; checked with `uv sync --locked --dry-run` on R&G's `pyproject.toml` and `uv.lock`), and the workflows set `UV_PYTHON=3.15.2` for that one step because `setup-uv` exports 3.14.11 for every later step (without it `uv sync` refuses R&G's project).
- Docker (the compose stack and the integration tests need it)
- `make`. [`uv`](https://docs.astral.sh/uv/) is installed into `.venv` by `make setup` (pinned `0.13.6`, as CI uses) if it is not on your `PATH`
- The platform libraries `platform-fastapicommon`, `pgcommon` and `eventcommon`. `uv.lock` resolves them from `https://pypi.org/simple`, so no private index or token is needed.
- For the integration tier only (and so for `make ci-full` and its 95 percent gate): R&G's checkout (`RG_DIR`) with its service running on :28080 (`make rg-up`); R&G's Model Gateway on :1975 with real local models (`make gateway-up-ollama` in R&G; override with `GATEWAY_BASE_URL`); IAM's real org-membership service on :28181 from our own compose (`make iam-up`, profile `iam`; `IAM_PEER_URL`; its images are private on GHCR, so `docker login ghcr.io` once); a checkout of IAM's repository for one contract test (`IAM_REPO_DIR`, default `~/Xpert-PMS/IAM/iam-org-membership`); and Tender's unzipped `ingestion-test-object` (`TENDER_TEST_OBJECT_DIR`). Without them the integration tests fail, and the 98 percent figure holds only on a machine that has them. See "Testing requirements".

## Development setup

```bash
git clone https://github.com/BCBP-SOLUTIONS-FZC-LLC/llm-ingestion
cd llm-ingestion
make setup          # .venv + uv sync --locked, .env from .env-example, the git hooks (make install-hooks)
make stack-up       # Postgres 19, PgBouncer, Valkey, OpenBao, Qdrant (compose project `ingestion-dev`)
make migrate        # the schema (needs MIGRATION_DATABASE_URL, set by .env)
make run            # the API process on :8080 (reads .env); /ready, /live, /health
make help           # every target
make lint           # verify the linter passes
make test           # unit and architecture tests (no Docker)
```

The stack uses its own ports (Postgres 25435, PgBouncer 25536, Valkey 26381, OpenBao 28200, Qdrant 26335 and 26336) so it can run beside R&G's. `make stack-down` removes the containers and their data.

To run the full set (needs Docker and the things above):

```bash
make ci             # lock-check + fmt-check + lint + typecheck + rls-check + test
make rg-checkout    # once: R&G's pinned commit (RG_SHA) exported into .cache/rg-<sha> with its venv
cp -R /path/to/ingestion-test-object .cache/ingestion-test-object   # once: Tender's test object
make stack-up rg-up # our stack, then R&G's real service on :28080
make test-prereqs   # lists anything still missing and the command that fixes it; starts nothing
make test-ci        # unit and integration in one coverage run (also checks the prerequisites first)
make cover-check    # the same, then the 95 percent gate; `make ci-full` is `make ci` plus this
```

`make test-ci`, `make test-integration` and `make cover-check` run `make test-prereqs` first, so a missing item stops them before the stack is started. The defaults (`RG_DIR`, `TENDER_TEST_OBJECT_DIR`, `IAM_REPO_DIR`) can be overridden on the command line. `make rg-up` starts R&G's real service from `RG_DIR` on port 28080, pointed at this stack; `make rg-down` stops only the process it started. Never run R&G's own `make run` for this: its target kills whatever listens on its port. `.cache/` is ignored by git and by the image build.

## Project layout

```
src/ingestion/
  domain/          state machine, version and chunk types, intake rules, quarantine reasons: stdlib only
  application/     use cases, ports (stores, Gateway, R&G, key service, events), stage logic
  infrastructure/  Postgres repositories, Qdrant adapter, Gateway, R&G, IAM and key-service clients, outbox, sandbox, config.py
  presentation/    api/internal.py, errors, identity, main.py (the app factory)
  engine/          the versioned API the workers import (no temporalio)
  corpusscope/     vendored from R&G: every Qdrant filter. Never edited here (src/VENDORED.md)
src/langconfig/    vendored from R&G: the lexical normaliser. Never edited here
migrations/corpus/ NNNN_name.up.sql + .down.sql, one set, in schema `ingestion` of `llm_corpus`
schemas/events/    one JSON Schema per published or consumed event type
api/asyncapi.yaml  docs/swagger/openapi.yaml    the event and REST contracts
scripts/           rg_service.sh, rg_migrate.py, rls_grep_check.py, engine_snapshot.py, init-db.sql
deploy/pgbouncer/  the PgBouncer user list of the local stack
tests/{unit,api,events,architecture,isolation,repository,integration,e2e,peers,realmodel}/, data/ and support_*.py   (R&G's folders; see Testing requirements)
```

The layer rules are enforced by `tests/architecture/test_dependency_rules.py`: `domain` imports the standard library and `ingestion.domain` only; `application` adds `fastapicommon.logging`; the other rules (DEP-1 to DEP-7, LLD 3.2) are in the LLD.

## Extending the service

### Adding a route

1. Add it to `src/ingestion/presentation/api/internal.py` with the `require_tenant` dependency. `create_app` raises `ConfigError` at start-up for any route without it (LLD 5.1).
2. Put the logic in a use case in `application/queries.py` (or a new module) that returns a result or raises `NotFound`, `BadRequest` or `Refused`; `presentation/errors.py` maps those to problem bodies. A new conflict code goes in `CONFLICTS` there and in LLD 22.1.
3. Add it to `docs/swagger/openapi.yaml`, `docs/contracts-register.md` and the LLD catalogue (5.2) in the same change. The contract files are kept by hand today, and `tests/events/test_event_contracts.py` compares the event schemas with the AsyncAPI document.

### Consuming or publishing an event

1. Add the JSON Schema to `schemas/events/` and the matching component to `api/asyncapi.yaml`; `tests/events/test_event_contracts.py` fails if the two disagree. Every object keeps additional properties allowed.
2. A published event is written through the outbox in the transaction of the state change (INT-1), never after it.
3. A consumed event is deduplicated on `(event_id, consumer)` in the transaction of its effect. An event for a version not yet written goes to `version_tombstone` or `pending_role` first (LLD 11.4).
4. Update `docs/contracts-register.md` and the LLD tables in 11.3 and 11.4.

### Adding a migration

1. Create `migrations/corpus/NNNN_name.up.sql` and `.down.sql` with the next number.
2. Every tenant table carries `tenant_id`, `ENABLE` and `FORCE ROW LEVEL SECURITY`, and policies on the per-transaction setting (LLD 4.4). `tests/isolation/` and `tests/integration/` must cover it.
3. Never touch an R&G table (DEP-5). The shared roles come from R&G's migrations, which run first (LLD 4.7).

### Adding a setting

1. Add the key to `Settings` in `infrastructure/config.py`. An address has no default (CFG-1); add it to `REQUIRED_OUTSIDE_LOCAL` if the service cannot run without it. The environment variable is the key in upper snake case.
2. Add it to LLD 16 and to `tests/unit/test_config.py`.

### Adding a quarantine or hold reason

Both lists are closed (LLD 22.2 and 22.3). Add the reason to `domain/reasons.py` and the LLD table together; Tender and the alerts read them.

## Testing requirements

| Tier | Where | Needs | Run with |
|---|---|---|---|
| Unit, api, events and architecture | `tests/unit`, `tests/api`, `tests/events`, `tests/architecture` | nothing | `make test` |
| Integration (also in `make cover-check`) | `tests/integration`, `tests/repository`, `tests/isolation`, `tests/e2e`, `tests/peers`, `tests/realmodel`, and the one test in `tests/unit/test_iam_gate.py` that reads IAM's swagger (marker `integration`) | `make stack-up`, `RG_DIR`, `TENDER_TEST_OBJECT_DIR`, R&G's IAM peer on 18081, and a checkout of IAM's repository (`IAM_REPO_DIR`, default `~/Xpert-PMS/IAM/iam-org-membership`) | `make test-integration RG_DIR=... TENDER_TEST_OBJECT_DIR=...` |

The folders are R&G's, and a folder says what is under test, not what it needs (the marker says that):

| Folder | What is in it |
|---|---|
| `unit` | pure rules and adapters, no service |
| `api` | the app built with `create_app` / `build_app` and called through `TestClient`: route authentication, route contract, start-up |
| `events` | the event contracts: `schemas/events` against `api/asyncapi.yaml` |
| `architecture` | the import and metric rules (DEP-1 to DEP-11, CI-6) |
| `isolation`, `repository` | tenant isolation, triggers, grants, the read view and migrations on real Postgres |
| `integration` | the stages and sweeps (use cases) on the real stack |
| `e2e` | the real app over real Postgres: routes I-1 to I-5, the API process |
| `peers` | our clients against the real peers: R&G, IAM, the key service (a failure there is a finding) |
| `realmodel` | our embed client against R&G's Gateway with a real local model |
| `data` | sample data a test reads; `support_*.py` at the root are the shared helpers |

Not copied from R&G: `usecase` (R&G's runs use cases on in-memory fakes, which the no-fakes rule forbids) and `gateway` (R&G's runs against its model stub). Every folder that needs the real stack shares one marker, `integration`, so `make test-integration` and `make cover-check` still run them all; `make test-e2e`, `make test-peers` and `make test-realmodel` run one folder. The shared fixtures (`db`, `env`, `corpus_env`) are in `tests/conftest.py`, not one conftest per folder.

- **No fakes.** A test proves a behaviour against the real thing: the real Postgres with row-level security, the real Qdrant, R&G's real service, the real IAM image, a real OpenBao. A peer's own stub for a service that is not finished may be used and must be recorded in `docs/build-tracker.md` section 4b. Do not write a stand-in for a peer, and do not add an AWS emulator, without the owner's word. Fault injection that wraps a real port is fine.
- **Evidence.** A build-tracker row is ticked `[l]` (built) when `make ci` is green, and `[x]` (proven) only on the real thing. Recount the ticks after every change and write the command that ran in section 6.
- **Coverage.** `make cover-check` runs unit and integration in one coverage run and enforces **95 percent** (98.36 percent measured on 16 December 2026); `make ci-full` includes it. GitHub runs the tests that need only the stack and R&G's service (unit, integration, e2e; `make cover-stack`, 95 percent, 97.87 measured on 23 December 2026) and leaves out the peer tests that need IAM, the Gateway or Tender's key. `Validate / Peers` runs everything at 95 percent once its prerequisites are supplied. New code needs tests that keep both numbers; never lower a floor to pass (`.github/scripts/coverage-gate.sh`).
- **Isolation tests are merge-blocking** (LLD 18.5): tenant A never sees tenant B, on both stores.

## Linting

```bash
make fmt        # ruff format
make fmt-check  # CI check
make lint       # ruff check
make typecheck  # mypy --strict
```

Ruff selects `E F I UP B D ANN` at line length 100. The two vendored trees (`src/ingestion/corpusscope`, `src/langconfig`) are excluded and are changed only by re-copying from R&G.

## Guardrails and forbidden patterns

- No `SET app.tenant_id` outside `SET LOCAL` or `set_config(..., true)` inside a transaction (`make rls-check`, CI-2). A session-wide setting leaks across pooled PgBouncer backends.
- No database driver (`asyncpg`, `psycopg`, `sqlalchemy`) imported anywhere in `src/ingestion` (DEP-4): every connection, setting and operation goes through `pgcommon`. Events, the outbox and the dedup of processed messages go through `eventcommon` only (DEP-9): consume with `Store.process` behind the `Once` port, never SQL on `processed_events`, `outbox_events` or `outbox_dead_letters`. `qdrant_client` only in `infrastructure/qdrant` and the vendored `corpusscope`. HTTP clients built in `infrastructure`, always with `forward_identity=False` (the key service is the one documented exception: plain httpx, because the platform factory forwards identity headers).
- Logs, metrics and traces go through `fastapicommon` only (DEP-8): no `logging`, `structlog`, `prometheus_client` or `opentelemetry` import and no `print` in `src/ingestion`; the architecture test fails on one. Use `fastapicommon.logging.get_logger`, `fastapicommon.metrics.new_counter` and friends, and `fastapicommon.telemetry.new_tracer`.
- No cipher code of ours (DEP-11): the key unwrap and the verifying decrypt are Platform's `platform-encryption`, imported only by `infrastructure/decrypt.py`; no `cryptography` import. Tests may use the library's write side to make objects (`tests/support_encryption.py`); production code stays decrypt only.
- No document content, id, tenant, tender or version in a log field or a metric label (LLD 15.3 lists the only label names allowed). No key or token in a log, ever.
- No plaintext data key outside the decrypt function (DEP-7).
- A delete, scroll or count on Qdrant goes through `corpusscope` with all four scope fields and the shard key. Never tender-wide or tenant-wide.
- Never edit `docs/legacy/`, the vendored code, or a generated contract's meaning without the LLD.

## Documentation update checklist

| What changed | Documents to update |
|---|---|
| New route | the route · `docs/swagger/openapi.yaml` · `docs/contracts-register.md` · LLD 5.2 |
| New event type (published or consumed) | `schemas/events/` · `api/asyncapi.yaml` · `docs/contracts-register.md` · LLD 11.3 or 11.4 |
| New setting | `Settings` · LLD 16 · `tests/unit/test_config.py` |
| New migration | `CHANGELOG.md` *Unreleased* with a short schema note · LLD 4.3 if a table is added |
| Changed stage, state or flow | the LLD section · `ARCHITECTURE.md` if a flow or invariant changes |
| New peer client or contract | `docs/contracts-register.md` · LLD 21 · `docs/open-items/` if a question is open |
| Anything built or proven | `docs/build-tracker.md` (the tick and the evidence row) |
| Release, image or workflow change | `VERSIONING.md` (including its *Planned* table) · `README.md` |
| An engine function or model | `make engine-snapshot` and a bump of `ENGINE_API_VERSION` |

## Branch naming

- `feat/<short-topic>`: new capability
- `fix/<short-topic>`: bug fix
- `docs/<short-topic>`: documentation-only change
- `chore/<short-topic>`: dependencies, tooling, CI, refactors with no behavioural change

Base new branches off the latest `main`.

## Pull request checklist

- [ ] `make ci` passes locally (`lock-check`, `fmt-check`, `lint`, `typecheck`, `rls-check`, `route-check`, `error-contract-check`, `test`, `build`), mirroring CI
- [ ] `make test-integration` passes if you touched a store, a route, a migration, a peer client or the engine
- [ ] New public functions have type annotations and docstrings
- [ ] New behaviour is covered by tests in the right tier; `make cover-stack` (95 percent) passes, and `make cover-check` (95 percent over everything) when you touched the key service, the IAM or Gateway clients or the peers' tests
- [ ] Contract changes made in the contract files, the contracts register and the LLD together
- [ ] `CHANGELOG.md` *Unreleased* updated (`changelog-check.yml` fails PRs that touch `src/`, `migrations/` or `schemas/` without it)
- [ ] `uv.lock` updated if dependencies changed (`make lock-check`)
- [ ] The documentation checklist above reviewed
- [ ] No new cross-tenant data path: row-level security and isolation tests added or updated for any tenant-scoped table
- [ ] No session-scoped `SET app.tenant_id`
- [ ] Contract changes called out in the PR description (route, event `type` or field, error code, setting, the read view) so [`VERSIONING.md`](VERSIONING.md)'s MAJOR and MINOR rules are applied

## Commit style

Keep messages concise; describe the *why*. Reference the LLD section or the invariant ID when it clarifies the change. Use a short imperative subject line (72 characters or fewer) and name the area:

```
fix(store): write the sentinel tender_id on every tenant-level chunk (ST-2)
feat(intake): accept an empty file as one 16-byte part (Tender B2)
docs: record Tender's T31 to T33 answers in open-items/tender.md
test(rls): add a cross-tenant read through the chunk view
```

## Deployment

**Partly in place.** A `Dockerfile` exists (`make docker-build`; base images are digest-pinned, `make pin-base-images` updates them and `.docker-digests`). Its default entrypoint is the API process (`uvicorn --factory ingestion.presentation.serve:build_app`); the migration Job runs from the same image with `--entrypoint python`. The queue consumers and outbox relay are not built (see [`VERSIONING.md`](VERSIONING.md)). No chart exists: that waits on Platform.

**On push to `main` and on pull requests** (`.github/workflows/ci.yml`, skipped for Markdown-only changes):

1. `validate-test` checks out R&G's pinned commit (with the organisation's `GO_PRIVATE_TOKEN`, in that one step), starts the compose stack and R&G's service, runs `make test-ci-stack` (unit, integration and e2e in one coverage run, with the per-file table) and enforces 95 percent.
2. `validate-quality` runs the lockfile check, `uv sync --locked`, `uv pip check`, the row-security grep, format, lint, `mypy --strict`, the Dockerfile digest check and `pip-audit`, in parallel with `validate-dependencies` (OWASP Dependency-Check at CVSS 7, using the organisation's `NVD_API_KEY`; skipped with a notice on a pull request that has no secret access).
3. `build-image` (`Build image (cache)`: Hadolint, then the cached build), then `trivy` (`Trivy CVE scan`: CRITICAL or HIGH with a fix fails) and `smoke` (`Smoke tests`: the migration Job and the API boot against the compose Postgres, PgBouncer, Qdrant and OpenBao, `/ready` is 200, the image runs as uid 10001, and `/ready` turns 503 with `/live` still 200 when Qdrant stops).
4. `pr-summary` waits for `validate-peers` and posts the results on pull requests, with the whole-suite coverage (the number `make test-ci` prints). It runs even if Peers fails, and says so.
5. `validate-peers` (`Validate / Peers`, not a required check) runs `make test-ci`, the whole suite at 95 percent (98.49 measured on GitHub), with IAM's service, R&G's Gateway over a real embedding model, IAM's repository and Tender's test key. It needs the secrets `GO_PRIVATE_TOKEN` and `TENDER_KEY_BACKUP` (set), and a token that can pull IAM's two private images; it says so when one is missing. The GHCR login lives in a throwaway Docker config that is deleted before any repository code runs, and image pulls retry because Docker Hub rate-limits shared runner IPs.
6. `push` (`Push image -> GHCR`, push events only, after every job above passes) builds the image again for linux/amd64, pushes it to GHCR by digest with no tag, scans that digest (the Trivy job's blocking settings), then tags the same digest (branch and `sha-`) and signs it with Cosign, with provenance and an SBOM. It cannot run before the first merge.

The organisation ruleset on `main` requires six checks (`Build image (cache)`, `Trivy CVE scan`, `Smoke tests`, `Validate / Quality / quality`, `Validate / Test / test`, `PR summary`), one code-owner approval, a linear history and resolved review threads; the job names above match it. Run `make trivy` locally (the pre-push hook does) to catch a CVE failure before pushing.

**Not in place:** pushing and signing an image, a release workflow, a chart and the staging and production stages. See the *Planned* table in [`VERSIONING.md`](VERSIONING.md).
