#!/usr/bin/env bash
# Boots the built image against the compose Postgres, PgBouncer, Qdrant and OpenBao: runs the
# migration Job, starts the API, and requires /ready = 200 (database, Qdrant and key service answer).
# Our migrations apply on a fresh stack without R&G's (checked), so no peer checkout is needed.
# Then it checks the image runs as the production user and that /ready turns 503 when Qdrant stops
# while /live stays 200. Usage: image-boot-check.sh <image>
set -euo pipefail
img=${1:?usage: image-boot-check.sh <image>}
net=${COMPOSE_NETWORK:-ingestion-dev_default}
admin='postgresql://ing_admin:devpassword@postgres:5432/llm_corpus'
app='postgresql://ing_app_login:devpassword@pgbouncer:5432/llm_corpus'
env_args=(
  -e APP_ENV=dev -e PG_BOUNCER_MODE=true -e DATABASE_URL="$app"
  -e QDRANT_URL=http://qdrant:6333 -e KEY_SERVICE_BASE_URL=http://openbao:8200
)
status() {  # status <path>: the HTTP status the running container answers, or none
  docker exec boot-check python -c "
import urllib.request as u, urllib.error as e
try: print(u.urlopen('http://127.0.0.1:8080$1', timeout=3).status)
except e.HTTPError as x: print(x.code)" 2>/dev/null || true
}
cleanup() {
  docker rm -f boot-check >/dev/null 2>&1 || true
  docker compose start qdrant >/dev/null 2>&1 || true
}
trap cleanup EXIT

docker run --rm --network "$net" --entrypoint python -e MIGRATION_DATABASE_URL="$admin" "$img" \
  -m ingestion.infrastructure.migrate
docker run -d --name boot-check --network "$net" "${env_args[@]}" "$img" >/dev/null
for _ in $(seq 1 30); do
  [ "$(status /ready)" = 200 ] && break
  sleep 2
done
[ "$(status /ready)" = 200 ] || { docker logs boot-check | tail -40; echo "::error::/ready never returned 200"; exit 1; }
echo "image booted: /ready 200"

uid=$(docker exec boot-check id -u)
[ "$uid" = 10001 ] || { echo "::error::image runs as uid ${uid}, expected 10001"; exit 1; }

docker compose stop qdrant >/dev/null
sleep 3
[ "$(status /ready)" = 503 ] || { echo "::error::/ready did not turn 503 with Qdrant stopped"; exit 1; }
[ "$(status /live)" = 200 ] || { echo "::error::/live must stay 200 when a dependency is down"; exit 1; }
echo "dependency down: /ready 503, /live 200"
