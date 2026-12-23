# Ingestion Service. GNU Make 3.81 compatible. Same layout as llm-retrieval-generation's Makefile:
# CONFIG, SETUP, PYTHON BASICS, LINT, TESTS, RUN, DOCKER, CI, BUILD, COVERAGE, CLEAN.

# -----------------------------
# CONFIG
# -----------------------------
-include .env

APP_NAME      ?= llm-ingestion
APP_ENV       ?= dev
APP_PORT      ?= 8080
VENV          ?= .venv
PY            ?= $(VENV)/bin/python
# uv from PATH, else the copy `make setup` installs into the venv.
UV            ?= $(shell command -v uv 2>/dev/null || echo $(VENV)/bin/uv)
BUILD_VERSION ?= $(shell git describe --tags --always --dirty 2>/dev/null || echo dev)

export APP_NAME APP_ENV BUILD_VERSION

# The migration Job's DSN: a direct Postgres connection, never PgBouncer (pgcommon reads it).
export MIGRATION_DATABASE_URL ?= postgresql://ing_admin:devpassword@localhost:25435/llm_corpus

# Test groups (pytest dirs / markers). The integration tier needs the real stack. The folders follow
# R&G's: unit, api, events, architecture, isolation, repository, integration, e2e, peers, realmodel.
TEST_UNIT_PATHS := tests/unit tests/api tests/events tests/architecture tests/isolation tests/repository

COMPOSE        = docker compose -f docker-compose.yml
# R&G's corpus migrations create the shared roles and must run first (LLD 4.7), so the integration
# tier needs a checkout of R&G. `make rg-checkout` exports R&G's pinned commit (RG_SHA) from RG_SOURCE
# into RG_DIR, read-only on R&G's repository (never its working copy, which may hold uncommitted
# edits), and installs its venv. Set RG_DIR to use another checkout.
RG_SOURCE     ?= ../llm-retrieval-generation
RG_SHA        ?= c0ca3be
RG_DIR        ?= .cache/rg-$(RG_SHA)
# Tender's unzipped ingestion-test-object folder (it holds key-backup.txt).
TENDER_TEST_OBJECT_DIR ?= .cache/ingestion-test-object
# A checkout of IAM's repository, for the one test that reads IAM's swagger at a pinned commit.
export IAM_REPO_DIR ?= $(HOME)/Xpert-PMS/IAM/iam-org-membership
# IAM's real image in R&G's compose stack (the owner runs it); the I-17 client test calls it.
ING_IAM_PORT  ?= 28181
ING_FLOCI_PORT ?= 24566
IAM_PEER_URL  ?= http://127.0.0.1:$(ING_IAM_PORT)
# The release.yml CVE gate, locally (`make trivy`): used when no local trivy is installed.
TRIVY_IMAGE   ?= ghcr.io/aquasecurity/trivy:latest

# -----------------------------
# SETUP
# -----------------------------

# `.env` is made by `make setup`, and by `run` and `migrate` when it is missing. It is not a Make target
# because `-include .env` would then create it on every invocation, even `make lint`.

.PHONY: setup
setup:
	test -f .env || { test -f .env-example && cp .env-example .env || true; }
	command -v uv >/dev/null 2>&1 || test -x $(VENV)/bin/uv || { \
	  test -x $(PY) || python3 -m venv $(VENV); \
	  echo "uv not found: installing into $(VENV)"; \
	  $(PY) -m pip install -q 'uv==0.13.6'; }
	# uv may have replaced the venv with one on the interpreter requires-python asks for (3.14), and that
	# venv has no uv in it (sync deletes the venv's own uv): run sync from a copy, then put the pinned uv back
	tmp=$$(mktemp) && cp "$(UV)" "$$tmp" && chmod +x "$$tmp" && "$$tmp" sync --locked && \
	  { test -x $(VENV)/bin/uv || "$$tmp" pip install -q --python $(PY) 'uv==0.13.6'; }; rc=$$?; rm -f "$$tmp"; exit $$rc
	$(MAKE) --no-print-directory install-hooks
	echo "Environment ready ($(VENV))"

# Copies .githooks/pre-commit and pre-push into .git/hooks (the same as `make setup` does).
.PHONY: install-hooks
install-hooks:
	if [ -d .git ]; then \
	  mkdir -p .git/hooks && cp .githooks/pre-commit .githooks/pre-push .git/hooks/ \
	    && chmod +x .git/hooks/pre-commit .git/hooks/pre-push && echo "Installed git hooks"; \
	else echo "not a git checkout; skipping hooks"; fi

.PHONY: help
help:
	@echo "Available commands:"
	@echo "  make setup           - create .venv and install deps (uv sync); copy .env-example if present; install git hooks"
	@echo "  make install-hooks   - install .githooks/pre-commit and pre-push into .git/hooks"
	@echo "  make lock            - refresh the lockfile (uv lock)"
	@echo "  make lock-check      - fail if uv.lock is stale vs pyproject.toml"
	@echo "  make fmt             - ruff format"
	@echo "  make fmt-check       - verify ruff formatting (mirrors CI)"
	@echo "  make lint            - ruff check"
	@echo "  make typecheck       - mypy --strict on src"
	@echo "  make test            - unit, api, events and architecture tests (no Docker)"
	@echo "  make test-unit       - the same paths, named explicitly"
	@echo "  make arch            - the architecture tests only (DEP-1 to DEP-11)"
	@echo "  make test-ci         - unit + integration in one coverage run (needs the real stack, RG_DIR, TENDER_TEST_OBJECT_DIR)"
	@echo "  make test-ci-stack   - unit + integration that need only the stack and R&G's service (what GitHub runs)"
	@echo "  make test-ci-unit    - the unit tier with coverage (no Docker; quick, about 67 percent)"
	@echo "  make test-integration - the integration tier on the real stack (needs RG_DIR and TENDER_TEST_OBJECT_DIR)"
	@echo "  make test-prereqs    - check what the integration tier needs; starts nothing"
	@echo "  make rg-checkout     - export R&G's commit RG_SHA into RG_DIR and install its venv"
	@echo "  make test-e2e        - tests/e2e: the real app over real Postgres (same prerequisites)"
	@echo "  make test-peers      - tests/peers: our clients against the real peers: R&G, IAM, the key service (same prerequisites)"
	@echo "  make test-realmodel  - tests/realmodel: our embed client against R&G's Gateway with a real local model (same prerequisites)"
	@echo "  make rls-check       - fail on a non-LOCAL SET app.tenant_id in src/ or migrations/ (CI-2, mirrors CI)"
	@echo "  make route-check     - every hosted route has exactly one OpenAPI operation, and no other does"
	@echo "  make error-contract-check - the 409 codes of the code, LLD 22.1 and the OpenAPI are the same"
	@echo "  make engine-snapshot - regenerate engine/api_snapshot.json after bumping ENGINE_API_VERSION"
	@echo "  make run             - run the API process locally (uvicorn, reads .env)"
	@echo "  make migrate         - apply the migrations (needs MIGRATION_DATABASE_URL)"
	@echo "  make stack-up        - start local infra: postgres + pgbouncer + valkey + openbao + qdrant (compose project ingestion-dev)"
	@echo "  make stack-down      - stop it and remove its containers and data"
	@echo "  make iam-up          - start IAM's real org-membership service (compose profile iam) on port $(ING_IAM_PORT)"
	@echo "  make iam-down        - stop only IAM's services"
	@echo "  make openbao-dev-token - write a decrypt-only token for the compose OpenBao to .local/openbao-token (APP_ENV=local only)"
	@echo "  make floci-up        - start floci (AWS emulator, profile aws) with our buckets, queues, topics on port $(ING_FLOCI_PORT); dev only"
	@echo "  make floci-down      - stop only floci"
	@echo "  make rg-up           - start R&G's real service from RG_DIR on our stack (port 28080)"
	@echo "  make rg-down         - stop only the process rg-up started"
	@echo "  make docker-build    - build the service image ($(APP_NAME):dev)"
	@echo "  make trivy           - build the image, then CVE-scan it as CI does (CRITICAL,HIGH, fixed only)"
	@echo "  make pin-base-images - fetch and pin SHA digests for the Dockerfile base images"
	@echo "  make vuln-check      - pip-audit on the locked deps"
	@echo "  make cover           - unit + integration coverage summary (same run as test-ci)"
	@echo "  make cover-check     - test-ci, then enforce 95 percent over unit and integration together"
	@echo "  make cover-stack     - test-ci-stack, then enforce 95 percent (what GitHub enforces)"
	@echo "  make metrics-lint    - the platform metrics linter over real scrapes (CI-6)"
	@echo "  make metrics-inventory - regenerate the platform metrics inventory from the pinned registry"
	@echo "  make tracker-status  - refresh the generated status section of docs/build-tracker.md"
	@echo "  make cover-unit      - test-ci-unit, then the quick unit-tier floor (67 percent)"
	@echo "  make ci              - lock-check + fmt-check + lint + typecheck + rls-check + route-check + error-contract-check + test + build"
	@echo "  make ci-full         - ci + cover-check (95 percent over unit and integration)"
	@echo "  make build           - build the sdist and wheel (uv build) into dist/"
	@echo "  make clean           - remove build artefacts"

# -----------------------------
# PYTHON BASICS
# -----------------------------

.PHONY: lock
lock:
	$(UV) lock

.PHONY: lock-check
lock-check:
	$(UV) lock --check

.PHONY: fmt
fmt:
	$(PY) -m ruff format src tests

.PHONY: fmt-check
fmt-check:
	$(PY) -m ruff format --check src tests
	@echo "ruff format: all files formatted"

# -----------------------------
# LINT
# -----------------------------

.PHONY: lint
lint:
	@echo "Running linter..."
	$(PY) -m ruff check src tests

.PHONY: typecheck
typecheck:
	$(PY) -m mypy src

# The code, docs/swagger/openapi.yaml and the LLD agree (R&G's route-check and error-contract-check).
.PHONY: route-check
route-check:
	$(PY) -m pytest tests/api/test_route_contract.py -k hosted -q

.PHONY: error-contract-check
error-contract-check:
	$(PY) -m pytest tests/api/test_route_contract.py -k conflict -q

# CI-2: no session-wide tenant setting anywhere (LLD 14.1; the same check R&G calls RLS-6).
.PHONY: rls-check
rls-check:
	$(PY) scripts/rls_grep_check.py src migrations

# -----------------------------
# TESTS
# -----------------------------

.PHONY: test
test:  ## unit + api + events + architecture (no Docker)
	$(PY) -m pytest

.PHONY: test-unit
test-unit:
	$(PY) -m pytest $(TEST_UNIT_PATHS)

.PHONY: arch
arch:
	$(PY) -m pytest tests/architecture

# The unit tier with coverage and no Docker: quick, about 67 percent. The pull-request pipeline runs
# `make test-ci-stack` instead (unit, integration and e2e on the stack and R&G's service).
.PHONY: test-ci-unit
test-ci-unit:
	$(PY) -m pytest --cov --cov-report=xml:coverage.xml --cov-report=term

# What the integration tier needs, checked before anything is started, so a missing item does not
# leave a stack running. It starts nothing: R&G's Gateway and peers run in R&G's own compose.
.PHONY: test-prereqs
test-prereqs:  ## check what the integration tier needs: R&G, its Gateway and IAM peer, IAM's repo, Tender's object
	@miss=0; \
	[ -x "$(RG_DIR)/.venv/bin/python" ] || { echo "missing: R&G's checkout with its venv at RG_DIR=$(RG_DIR)  ->  make rg-checkout (or set RG_DIR)"; miss=1; }; \
	[ -f "$(TENDER_TEST_OBJECT_DIR)/key-backup.txt" ] || { echo "missing: Tender's test object at TENDER_TEST_OBJECT_DIR=$(TENDER_TEST_OBJECT_DIR)  ->  unzip ingestion-test-object.zip so key-backup.txt is in that folder (or set the variable)"; miss=1; }; \
	git -C "$(IAM_REPO_DIR)" rev-parse --git-dir >/dev/null 2>&1 || { echo "missing: IAM's repository at IAM_REPO_DIR=$(IAM_REPO_DIR)  ->  clone iam-org-membership there (or set the variable)"; miss=1; }; \
	curl -fsS -m 3 http://127.0.0.1:28080/ready >/dev/null 2>&1 || { echo "missing: R&G's service on :28080  ->  make stack-up rg-up"; miss=1; }; \
	[ "$$(curl -s -m 3 -o /dev/null -w '%{http_code}' http://127.0.0.1:1975/)" != 000 ] || { echo "missing: R&G's Model Gateway on :1975 with real models  ->  make gateway-up-ollama in R&G's repository"; miss=1; }; \
	[ "$$(curl -s -m 3 -o /dev/null -w '%{http_code}' $(IAM_PEER_URL)/)" != 000 ] || { echo "missing: IAM's service on $(IAM_PEER_URL)  ->  make iam-up"; miss=1; }; \
	[ $$miss = 0 ] || { echo "the integration tier needs the items above; nothing was started"; exit 1; }

# R&G's pinned commit, exported into RG_DIR with its own venv. R&G's repository is only read.
.PHONY: rg-checkout
rg-checkout:  ## export R&G's commit RG_SHA from RG_SOURCE into RG_DIR and install its venv
	@git -C "$(RG_SOURCE)" cat-file -e "$(RG_SHA)^{commit}" || { echo "R&G's repository at RG_SOURCE=$(RG_SOURCE) has no commit $(RG_SHA)"; exit 1; }
	@test -f "$(RG_DIR)/pyproject.toml" || { mkdir -p "$(RG_DIR)" && git -C "$(RG_SOURCE)" archive "$(RG_SHA)" | tar -x -C "$(RG_DIR)"; }
	cd "$(RG_DIR)" && $(UV) sync --locked

# Unit and integration tests in one coverage run, as R&G's test-ci is: the number the 95 percent
# gate counts. Needs the real stack and what `make test-prereqs` lists (see CONTRIBUTING.md).
.PHONY: test-ci
test-ci: test-prereqs stack-up floci-up  ## see `make test-prereqs` for what it needs
	RG_DIR=$(RG_DIR) TENDER_TEST_OBJECT_DIR=$(TENDER_TEST_OBJECT_DIR) IAM_PEER_URL=$(IAM_PEER_URL) $(PY) -m pytest -m "integration or not integration" --cov --cov-report=xml:coverage.xml --cov-report=term

# What GitHub runs: unit and integration in one coverage run, without the three folders that need
# a peer GitHub does not have (peers: IAM's image and Tender's test object; realmodel: the
# Gateway's models). The e2e tests run: they need only the stack. floci (S3, SNS, SQS, Glue, for Built
# only) and a Temporal dev server (downloaded on first use into TEMPORAL_DOWNLOAD_DIR) also run: with
# REQUIRE_FLOCI=1 a missing floci fails a test instead of skipping it. Needs the stack, floci and
# R&G's service on :28080 (`make stack-up rg-up`); the tenant-purge tests also need IAM's real service
# and skip without it (`Validate / Peers` has it).
# `make test-ci` runs all of it and is the number the 95 percent gate counts.
.PHONY: test-ci-stack
test-ci-stack: stack-up floci-up  ## unit + integration that need only the stack, floci and R&G's service (what GitHub runs)
	@[ -x "$(RG_DIR)/.venv/bin/python" ] || { echo "missing: R&G's checkout with its venv at RG_DIR=$(RG_DIR)  ->  make rg-checkout"; exit 1; }
	@curl -fsS -m 3 http://127.0.0.1:28080/ready >/dev/null 2>&1 || { echo "missing: R&G's service on :28080  ->  make rg-up"; exit 1; }
	RG_DIR=$(RG_DIR) $(PY) -m pytest -m "integration or not integration" --ignore=tests/peers/test_iam_i17.py --ignore=tests/peers/test_iam_swagger.py --ignore=tests/peers/test_client_faults.py --ignore=tests/peers/test_search_through_rg.py --ignore=tests/peers/test_source_read_tender_object.py --ignore=tests/peers/test_tender_object_format.py --ignore=tests/realmodel --cov --cov-report=xml:coverage.xml --cov-report=term

# Needs RG_DIR: a checkout of R&G whose corpus migrations run first (LLD 4.7).
# Also needs TENDER_TEST_OBJECT_DIR: Tender's unzipped ingestion-test-object folder (key-backup.txt).
.PHONY: test-integration
test-integration: test-prereqs stack-up  ## see `make test-prereqs` for what it needs
	RG_DIR=$(RG_DIR) TENDER_TEST_OBJECT_DIR=$(TENDER_TEST_OBJECT_DIR) IAM_PEER_URL=$(IAM_PEER_URL) $(PY) -m pytest -m integration $(INTEGRATION_PATHS)

# One folder of the integration tier, as R&G's test-e2e, test-peers and test-realmodel are. They
# share the marker (`integration`), so `make test-integration` and `make test-ci` still run them all.
.PHONY: test-e2e
test-e2e:  ## the real app over real Postgres
	$(MAKE) test-integration INTEGRATION_PATHS=tests/e2e

# The Enterprise Platform Observability Standard (CI-6): the platform's own linter over real scrapes
# of the API and of the engine under the workers' identity. Needs the stack and R&G's service.
.PHONY: metrics-lint
metrics-lint:  ## the platform metrics linter over real scrapes (needs the stack and R&G's service)
	$(MAKE) test-integration INTEGRATION_PATHS=tests/e2e/test_metrics_lint.py

.PHONY: metrics-inventory
metrics-inventory:  ## regenerate docs/observability/platform-observability-inventory.md from the pinned registry
	.venv/bin/fastapicommon-metricslint inventory -o docs/observability/platform-observability-inventory.md

.PHONY: test-peers
test-peers:  ## our clients against the real peers; a failure is a finding, not a bug to hide
	$(MAKE) test-integration INTEGRATION_PATHS=tests/peers

.PHONY: test-realmodel
test-realmodel:  ## our embed client against R&G's Gateway with a real local model (make gateway-up-ollama in R&G first)
	$(MAKE) test-integration INTEGRATION_PATHS=tests/realmodel

.PHONY: engine-snapshot
engine-snapshot:
	$(PY) scripts/engine_snapshot.py

# -----------------------------
# RUN
# -----------------------------

# The API process (LLD 17.1): no queue consumers or outbox relay yet. Stop it with Ctrl-C; this
# target does not kill whatever else listens on the port.
.PHONY: run
run:
	@test -f .env || { cp .env-example .env && echo "Created .env from .env-example"; }
	bash -c 'set -a && [ -f .env ] && source .env; set +a && BUILD_VERSION=$(BUILD_VERSION) $(PY) -m uvicorn --factory ingestion.presentation.serve:build_app --host 0.0.0.0 --port $(APP_PORT)'

.PHONY: migrate
migrate:
	@test -f .env || { cp .env-example .env && echo "Created .env from .env-example"; }
	bash -c 'set -a && [ -f .env ] && source .env; set +a && $(PY) -m ingestion.infrastructure.migrate'

# -----------------------------
# DOCKER
# -----------------------------

.PHONY: stack-up
stack-up:
	@echo "Starting local infra..."
	$(COMPOSE) up -d --wait

.PHONY: stack-down
stack-down:
	@echo "Stopping local containers..."
	$(COMPOSE) --profile iam down -v

# IAM's real org-membership service and its own Postgres, Valkey, floci and catalog-admin (compose
# profile `iam`, deploy/iam/README.md) on ING_IAM_PORT. The images are private on GHCR: `docker login
# ghcr.io` with a token that can read packages, once.
.PHONY: iam-up
iam-up:  ## start IAM's real org-membership service (profile iam) on ING_IAM_PORT
	$(COMPOSE) --profile iam up -d --wait iam-postgres iam-valkey iam-floci iam-catalog-admin iam-org-membership
	@for i in $$(seq 1 60); do \
	  [ "$$(curl -s -o /dev/null -w '%{http_code}' -m 2 $(IAM_PEER_URL)/healthz)" = 200 ] && { echo "IAM up on $(IAM_PEER_URL)"; exit 0; }; \
	  sleep 2; \
	done; \
	echo "IAM did not answer /healthz on $(IAM_PEER_URL)"; $(COMPOSE) --profile iam logs --tail 40 iam-org-membership; exit 1

.PHONY: iam-down
iam-down:  ## stop and remove only the IAM services of profile iam
	$(COMPOSE) --profile iam rm -sfv iam-org-membership iam-catalog-admin iam-floci iam-valkey iam-postgres

# floci (an AWS emulator: S3, SNS, SQS; profile `aws`) on ING_FLOCI_PORT. Dev only, never Proven.
# A decrypt-only token on transit/decrypt/tender-document-* for the compose OpenBao (dev mode). The
# library takes a token file only when APP_ENV=local (set OPENBAO_TOKEN_FILE to this file).
.PHONY: openbao-dev-token
openbao-dev-token:  ## write a decrypt-only token for the compose OpenBao to .local/openbao-token (local only)
	$(PY) scripts/openbao_dev_token.py .local/openbao-token

.PHONY: floci-up
floci-up:  ## start floci with our buckets, queues and topics (deploy/floci/init-floci.sh)
	$(COMPOSE) --profile aws up -d --wait floci

.PHONY: floci-down
floci-down:  ## stop and remove only floci
	$(COMPOSE) --profile aws rm -sfv floci

# R&G's real service from RG_DIR on our stack, port 28080 (see scripts/rg_service.sh).
.PHONY: rg-up
rg-up:
	RG_DIR=$(RG_DIR) scripts/rg_service.sh start

.PHONY: rg-down
rg-down:
	RG_DIR=$(RG_DIR) scripts/rg_service.sh stop

# docker-build: the service image, tagged llm-ingestion:dev (BUILD_VERSION stamps the label).
.PHONY: docker-build
docker-build:
	docker build --build-arg BUILD_VERSION=$(BUILD_VERSION) -t $(APP_NAME):dev .

# trivy: the CI CVE gate, locally. Scans the image docker-build just made for CRITICAL/HIGH
# findings that have a fix; exits non-zero on any. Uses a local trivy if installed, else the
# TRIVY_IMAGE container (the Docker socket is mounted so it can read the local image).
.PHONY: trivy
trivy: docker-build
	@if command -v trivy >/dev/null 2>&1; then \
	  trivy image --ignorefile .trivyignore --ignore-unfixed --vuln-type os,library --severity CRITICAL,HIGH --exit-code 1 $(APP_NAME):dev; \
	 else \
	  docker run --rm -v /var/run/docker.sock:/var/run/docker.sock -v $$HOME/.cache/trivy:/root/.cache/ -v "$$PWD/.trivyignore:/.trivyignore:ro" "$(TRIVY_IMAGE)" \
	    image --ignorefile /.trivyignore --ignore-unfixed --vuln-type os,library --severity CRITICAL,HIGH --exit-code 1 $(APP_NAME):dev; \
	 fi

# pin-base-images: fetch and pin the current SHA digests for the Dockerfile base images. Writes the
# digests to the Dockerfile FROM lines and to .docker-digests (a checked-in provenance record).
.PHONY: pin-base-images
pin-base-images:
	@set -e; \
	 for img in python:3.14.11-slim-trixie ghcr.io/astral-sh/uv:0.13.12; do \
	   d=$$(docker buildx imagetools inspect $$img --format '{{.Manifest.Digest}}'); \
	   sed -i.bak -E "s|$$img(@sha256:[0-9a-f]+)?|$$img@$$d|" Dockerfile && rm -f Dockerfile.bak; \
	   echo "$$img $$d"; \
	 done > .docker-digests; \
	 echo "Digests written to .docker-digests: commit both Dockerfile and .docker-digests"

.PHONY: vuln-check
vuln-check:
	# CVE-2026-137940 (Pillow 13.0.0, GHSA-rr9w-vmjp-9cg9): an ImageMath integer divide or modulo of a
	# mode-I TIFF crashes the process. No fixed Pillow release exists (13.0.0 is the latest on PyPI on
	# 23 December 2026) and this service never calls ImageMath: Pillow is used only to flatten, resize and
	# JPEG-encode rendered pages inside the parse sandbox (infrastructure/parsing/render.py). Remove the
	# ignore when Pillow publishes a fix (open item B13).
	$(UV) run --with pip-audit pip-audit --skip-editable --ignore-vuln CVE-2026-137940

# -----------------------------
# CI
# -----------------------------

# Gates present today. CI-4, CI-8 and CI-9 are added by the slice that creates what they check;
# see docs/preflight.md.
.PHONY: ci
ci: lock-check fmt-check lint typecheck rls-check route-check error-contract-check test build

# ci plus the tests that need the real containers.
.PHONY: ci-full
ci-full: ci cover-check

# -----------------------------
# BUILD
# -----------------------------

.PHONY: build
build:
	$(UV) build --out-dir dist

# -----------------------------
# COVERAGE
# -----------------------------

.PHONY: cover
cover: test-ci

# The 95 percent gate over unit and integration together (R&G's cover-check is the same), on a
# machine with the real stack.
.PHONY: cover-check
cover-check: test-ci
	COVERAGE_THRESHOLD=95 PY=$(PY) bash .github/scripts/coverage-gate.sh

# What GitHub enforces: test-ci-stack, then 95 percent (97.87 measured on 23 December 2026; it was 93.91 against a floor of 93 on 17 December).
.PHONY: cover-stack
cover-stack: test-ci-stack
	COVERAGE_THRESHOLD=95 PY=$(PY) bash .github/scripts/coverage-gate.sh

# The quick unit-tier floor of .github/scripts/coverage-gate.sh, with no Docker.
# Refresh the generated status block at the top of docs/build-tracker.md (rows, tests, LLD registers).
.PHONY: tracker-status
tracker-status:  ## refresh the generated status section of docs/build-tracker.md
	$(PY) scripts/tracker_status.py

.PHONY: cover-unit
cover-unit: test-ci-unit
	PY=$(PY) bash .github/scripts/coverage-gate.sh

# -----------------------------
# CLEAN
# -----------------------------

.PHONY: clean
clean:
	rm -rf htmlcov dist .pytest_cache .mypy_cache .ruff_cache
	rm -f coverage.xml .coverage
