#!/usr/bin/env bash
# Start or stop R&G's real service from a checkout (RG_DIR), pointed at OUR local stack, on port 28080.
# Never `make run` in R&G's repo: its target kills whatever listens on its port. This script stops
# only the process it started (pid file). R&G's checkout needs its own venv (`uv sync --locked`).
set -euo pipefail
: "${RG_DIR:?RG_DIR must point at a checkout of R&G}"
PORT="${RG_SERVICE_PORT:-28080}"
STATE="${RG_STATE_DIR:-.local}"
mkdir -p "$STATE"
PIDFILE="$STATE/rg-service.pid"
case "${1:-}" in
  start)
    # curl, not lsof: a GitHub runner may not have lsof. Any HTTP listener on the port answers.
    if curl -s -m 2 -o /dev/null "http://127.0.0.1:$PORT/"; then echo "port $PORT in use; not starting"; exit 1; fi
    cd "$RG_DIR"
    export APP_ENV=dev APP_PORT="$PORT" PG_BOUNCER_MODE=true PG_MAX_CONNS=10
    export PG_STATEMENT_TIMEOUT=30s PG_LOCK_TIMEOUT=5s PG_ACQUIRE_TIMEOUT=10s
    export CORPUS_DATABASE_URL="postgresql://rag_app_login:devpassword@localhost:${ING_PGBOUNCER_PORT:-25536}/llm_corpus"
    export GENERATION_DATABASE_URL="postgresql://rag_app_login:devpassword@localhost:${ING_PGBOUNCER_PORT:-25536}/llm_generation"
    export CORPUS_MIGRATION_DATABASE_URL="postgresql://ing_admin:devpassword@localhost:${ING_PG_PORT:-25435}/llm_corpus"
    export GENERATION_MIGRATION_DATABASE_URL="postgresql://ing_admin:devpassword@localhost:${ING_PG_PORT:-25435}/llm_generation"
    export VALKEY_URL="redis://localhost:${ING_VALKEY_PORT:-26381}/0" QDRANT_URL="http://localhost:${ING_QDRANT_REST_PORT:-26335}"
    export EVENTS_ENABLED=false TEMPORAL_ADDRESS='' ENABLE_METRICS=false ENABLE_TRACING=false
    # Search (R-1) embeds the query through the Gateway (A4.9): point it at a real one. The Tender
    # address is left unreachable on purpose: no Tender runs here, so R&G uses its own platform
    # default pack and marks the answer degraded (LLD 6.1, LD-14). It is not a stand-in.
    export GATEWAY_BASE_URL="${GATEWAY_BASE_URL:-http://127.0.0.1:1975}" TENDER_BASE_URL="${TENDER_BASE_URL:-http://127.0.0.1:9}"
    # The lexical half reads our versioned view, as R&G's charts set it (default is another table).
    # R&G's query refiner (its flag llm.refiner.query) runs a chat model on the same local Ollama as the
    # embedding, and its 150 ms deadline leaves that model busy, so R&G's 300 ms query embed times out
    # and trips its breaker. Switched off here; R&G reports an absent refinement block, no marker.
    export REFINER_QUERY_ENABLED="${REFINER_QUERY_ENABLED:-false}"
    export LEXICAL_CHUNKS_TABLE="${LEXICAL_CHUNKS_TABLE:-ingestion.v_chunk_read_v1}"
    .venv/bin/python -m rag.infrastructure.persistence.migrate
    OUT="$OLDPWD/$STATE/rg-service.log"
    nohup .venv/bin/python -m uvicorn --factory rag.presentation.main:create_app --host 127.0.0.1 --port "$PORT" >"$OUT" 2>&1 &
    echo $! >"$OLDPWD/$PIDFILE"
    for _ in $(seq 1 60); do
      curl -fsS -m 2 "http://127.0.0.1:$PORT/ready" >/dev/null 2>&1 && { echo "R&G up on $PORT (pid $(cat "$OLDPWD/$PIDFILE"))"; exit 0; }
      sleep 1
    done
    echo "R&G did not become ready; see $OUT"; exit 1 ;;
  stop)
    [ -f "$PIDFILE" ] && kill "$(cat "$PIDFILE")" 2>/dev/null && rm -f "$PIDFILE" && echo stopped || echo "nothing to stop" ;;
  *) echo "usage: RG_DIR=... $0 start|stop"; exit 2 ;;
esac
