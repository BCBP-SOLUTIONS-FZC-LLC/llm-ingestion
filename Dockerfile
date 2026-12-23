# Pin base images to SHA digests for reproducible, supply-chain-safe builds.
# Update with: make pin-base-images  (requires docker and network access)
# Current digests are tracked in .docker-digests; CI (validate-quality.yml, "Dockerfile base image
# digest check") fails when the two disagree: a bump to one must update the other.
FROM ghcr.io/astral-sh/uv:0.13.12@sha256:9a080616fc96583cc7014041433121eec66b0e00d255a25b4d9ba81397716fbb AS uv

FROM python:3.14.11-slim-trixie@sha256:f184ac0582d6fbb935f7398493e0e2dc0a378afb0ee0ce9fe9cf42529e419f76 AS builder

COPY --from=uv /uv /usr/local/bin/uv

# Bytecode is compiled once here; the runtime image has no compiler and a read-only code tree.
ENV UV_COMPILE_BYTECODE=1 \
    UV_LINK_MODE=copy \
    UV_PYTHON_DOWNLOADS=never

WORKDIR /app

# Dependencies first (a layer that changes only with uv.lock). The platform libraries
# (platform-fastapicommon, pgcommon, eventcommon) resolve from the registry recorded in uv.lock.
COPY pyproject.toml uv.lock ./
RUN uv sync --locked --no-dev --no-install-project

# The package is installed editable at /app/src: migrate.py finds migrations/ relative to its own
# location (three levels above it), so the runtime image keeps this layout.
COPY src ./src
RUN uv sync --locked --no-dev

FROM python:3.14.11-slim-trixie@sha256:f184ac0582d6fbb935f7398493e0e2dc0a378afb0ee0ce9fe9cf42529e419f76

ARG BUILD_VERSION=dev

# Nothing installs at runtime: drop pip, whose vendored libraries a CVE scan can flag.
RUN python -m pip uninstall -y pip && rm -rf /usr/local/lib/python3.14/site-packages/pip*

# The pinned trixie base ships libzstd1 1.5.7+dfsg-1 (CVE-2026-124851, fixed in +deb13u1) and
# OpenSSL 3.5.9-1~deb13u1 (CVE-2026-107494 and CVE-2026-124709, QUIC denial of service, fixed in
# 3.5.10-1~deb13u1) and glibc 2.41-12+deb13u5 (CVE-2026-136270, fixed in +deb13u6) and shadow-utils
# 1:4.17.4-2 (`passwd` and `login.defs`, CVE-2026-150246, fixed in 1:4.17.5-0+deb13u1; found by the
# first run of `Trivy CVE scan` on GitHub, 16 December 2026), which the CVE scan flags: upgrade only
# those until the base image is republished, then drop this layer.
# (Started from llm-retrieval-generation, which pins the same base digest; re-checked by `make trivy`.)
RUN apt-get update && \
    apt-get install -y --no-install-recommends --only-upgrade \
        libzstd1 libssl3t64 openssl openssl-provider-legacy libc6 libc-bin passwd login.defs && \
    rm -rf /var/lib/apt/lists/*
ENV BUILD_VERSION=${BUILD_VERSION} \
    PATH="/app/.venv/bin:$PATH" \
    PYTHONUNBUFFERED=1 \
    PYTHONDONTWRITEBYTECODE=1

LABEL org.opencontainers.image.title="llm-ingestion" \
      org.opencontainers.image.source="https://github.com/BCBP-SOLUTIONS-FZC-LLC/llm-ingestion" \
      org.opencontainers.image.vendor="BCBP Solutions FZC LLC" \
      org.opencontainers.image.revision="${BUILD_VERSION}"

# Numeric, non-root user so a Kubernetes runAsNonRoot check can verify it.
RUN groupadd --system --gid 10001 app && \
    useradd --system --uid 10001 --gid app --no-create-home --shell /usr/sbin/nologin app

WORKDIR /app
COPY --from=builder --chown=10001:10001 /app/.venv /app/.venv
COPY --from=builder --chown=10001:10001 /app/src /app/src
# Runtime data the code reads: the DDL for the pre-deploy migration Job (LLD 17.1).
COPY --chown=10001:10001 migrations ./migrations
# and the event schemas the outbox relay validates every payload against (LLD 11.6).
COPY --chown=10001:10001 schemas ./schemas

USER 10001:10001

EXPOSE 8080

# Liveness only: /ready depends on the database, Qdrant and the key service, and Kubernetes probes it
# itself. This lets plain `docker run` / compose see a dead process; the chart's probes are
# authoritative.
HEALTHCHECK --interval=15s --timeout=3s --start-period=30s --retries=3 \
  CMD ["python", "-c", "import urllib.request as u; u.urlopen('http://127.0.0.1:8080/live', timeout=2)"]

# keep-alive 65 s outlives a load balancer's 60 s idle timeout; graceful shutdown 35 s outlasts the
# platform library's default request timeout (30 s), so a request is never cut by the server stop.
# The same image runs two entrypoints; the deployment chooses by command:
#   API (default)   uvicorn --factory ingestion.presentation.serve:build_app
#                   the API, the queue consumers and the outbox relay for every queue and topic
#                   whose address is set (LLD 17.2); /ready probes the queues and Temporal too
#   migrations      python -m ingestion.infrastructure.migrate   (pre-deploy Job, never on boot;
#                   needs MIGRATION_DATABASE_URL, a direct Postgres DSN; run it with `--entrypoint python`)
ENTRYPOINT ["uvicorn", "--factory", "ingestion.presentation.serve:build_app", "--host", "0.0.0.0", "--port", "8080", "--timeout-keep-alive", "65", "--timeout-graceful-shutdown", "35"]
