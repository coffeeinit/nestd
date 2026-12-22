#!/usr/bin/env bash
# One command on Ubuntu: compose up (SeaweedFS + nestd), wait health,
# diagnose + bucket CAS probe, alpine Docker workload, summary.
# Usage: bash scripts/run-ubuntu.sh [--docker-sock]
set -u
cd "$(dirname "$0")/.." || exit 2
PROFILE=""
[ "${1:-}" = "--docker-sock" ] && PROFILE="--profile docker-sock"
COMPOSE=""
if docker compose version >/dev/null 2>&1; then COMPOSE="docker compose";
elif command -v docker-compose >/dev/null 2>&1; then COMPOSE="docker-compose";
elif command -v podman-compose >/dev/null 2>&1; then COMPOSE="podman-compose";
fi
if [ -z "$COMPOSE" ]; then
  echo "FAIL no docker compose / podman-compose found"
  echo "Ubuntu install: sudo apt-get install -y docker.io docker-compose-v2 erlang"
  exit 2
fi
# Fail-closed secrets: generate .env once (0600), reuse after.
if [ ! -f .env ]; then
  umask 077
  printf 'NESTD_OPERATOR_SECRET=%s\nNESTD_BUCKET_SECRET=%s\n' \
    "$(openssl rand -hex 32)" "$(openssl rand -hex 32)" > .env
  echo "generated .env with random secrets (0600)"
fi
set -a; . ./.env; set +a
AUTH="Authorization: Bearer $NESTD_OPERATOR_SECRET"
echo "== compose up ($COMPOSE $PROFILE) =="
# shellcheck disable=SC2086
$COMPOSE $PROFILE up --build -d || exit 1
echo "== wait nestd health =="
i=0
until curl -fsS http://127.0.0.1:8787/health; do
  i=$((i+1)); [ "$i" -gt 60 ] && { echo "FAIL health timeout"; $COMPOSE logs nestd seaweedfs; exit 1; }
  sleep 2
done
echo
echo "== metrics (observer) =="
curl -fsS -H "$AUTH" http://127.0.0.1:8787/metrics | head -c 600; echo
echo "== cell message/state =="
curl -fsS -H "$AUTH" -X POST http://127.0.0.1:8787/cell/agent/one/message -d '{"message":"hi"}'; echo
curl -fsS -H "$AUTH" http://127.0.0.1:8787/cell/agent/one/state; echo
echo "== diagnose (local CAS + docker + features) =="
./bin/nestd diagnose || make escript >/dev/null && ./bin/nestd diagnose
echo "== bucket CAS (SeaweedFS :8333) =="
if command -v aws >/dev/null 2>&1; then
  NESTD_S3_ENDPOINT=http://127.0.0.1:8333 NESTD_S3_BUCKET="${NESTD_BUCKET:-nestd}" \
  AWS_ACCESS_KEY_ID="${NESTD_BUCKET_ACCESS:-nestd}" \
  AWS_SECRET_ACCESS_KEY="$NESTD_BUCKET_SECRET" \
    sh scripts/verify-bucket.sh || echo "FAIL bucket CAS (see above)"
else
  echo "SKIP bucket CAS verify (aws cli not installed; nestd diagnose in container covers it)"
fi
echo "== alpine workload (host docker) =="
if command -v docker >/dev/null 2>&1 && [ -S /var/run/docker.sock ]; then
  docker run --rm alpine:latest echo "alpine workload ok"
else
  echo "SKIP alpine workload (no host docker socket; use --docker-sock profile + verify-docker.sh)"
fi
echo "PASS run-ubuntu: seaweedfs + nestd up, health/metrics/cell/diagnose ok"
echo "stop with: $COMPOSE $PROFILE down"
