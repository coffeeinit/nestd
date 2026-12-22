#!/usr/bin/env bash
# One command on Ubuntu: compose up (SeaweedFS + nestd), wait health,
# diagnose + bucket CAS probe, alpine Docker workload, summary.
# Usage: bash scripts/run-ubuntu.sh [--docker-sock]
# PASS is printed only when every non-skipped check passed;
# any failure exits nonzero (set -euo pipefail + tracked FAIL).
set -euo pipefail
cd "$(dirname "$0")/.."
PROFILE=""
[ "${1:-}" = "--docker-sock" ] && PROFILE="--profile docker-sock"
FAIL=0
note_fail() { echo "FAIL $1"; FAIL=1; }
COMPOSE=""
if docker compose version >/dev/null 2>&1; then COMPOSE="docker compose";
elif command -v docker-compose >/dev/null 2>&1; then COMPOSE="docker-compose";
elif command -v podman-compose >/dev/null 2>&1; then COMPOSE="podman-compose";
fi
if [ -z "$COMPOSE" ]; then
  echo "FAIL no docker compose / podman-compose found" >&2
  echo "Ubuntu install: sudo apt-get install -y docker.io docker-compose-v2 erlang" >&2
  exit 2
fi
# Fail-closed secrets: generate .env once (0600), reuse after.
# Operator secret, data token and bucket secret are distinct.
if [ ! -f .env ]; then
  umask 077
  printf 'NESTD_OPERATOR_SECRET=%s\nNESTD_DATA_TOKEN=%s\nNESTD_BUCKET_SECRET=%s\n' \
    "$(openssl rand -hex 32)" "$(openssl rand -hex 32)" \
    "$(openssl rand -hex 32)" > .env
  echo "generated .env with random distinct secrets (0600)"
fi
set -a; . ./.env; set +a
: "${NESTD_OPERATOR_SECRET:?missing in .env}"
: "${NESTD_DATA_TOKEN:?missing in .env (delete .env to regenerate)}"
: "${NESTD_BUCKET_SECRET:?missing in .env}"
AUTH="Authorization: Bearer $NESTD_DATA_TOKEN"
echo "== compose up ($COMPOSE $PROFILE) =="
# shellcheck disable=SC2086
$COMPOSE $PROFILE up --build -d
echo "== wait nestd health =="
i=0
until curl -fsS http://127.0.0.1:8787/health; do
  i=$((i+1))
  if [ "$i" -gt 60 ]; then
    echo "FAIL health timeout" >&2
    # shellcheck disable=SC2086
    $COMPOSE logs nestd seaweedfs || true
    exit 1
  fi
  sleep 2
done
echo
echo "== metrics (observer) =="
curl -fsS -H "$AUTH" http://127.0.0.1:8787/metrics | head -c 600; echo
echo "== cell message/state =="
curl -fsS -H "$AUTH" -X POST http://127.0.0.1:8787/cell/agent/one/message -d '{"message":"hi"}'; echo
curl -fsS -H "$AUTH" http://127.0.0.1:8787/cell/agent/one/state; echo
echo "== diagnose (local CAS + docker + features) =="
if ! ./bin/nestd diagnose; then
  make escript >/dev/null
  ./bin/nestd diagnose || note_fail "diagnose"
fi
echo "== bucket CAS (SeaweedFS :8333) =="
if command -v aws >/dev/null 2>&1; then
  NESTD_S3_ENDPOINT=http://127.0.0.1:8333 NESTD_S3_BUCKET="${NESTD_BUCKET:-nestd}" \
  AWS_ACCESS_KEY_ID="${NESTD_BUCKET_ACCESS:-nestd}" \
  AWS_SECRET_ACCESS_KEY="$NESTD_BUCKET_SECRET" \
    sh scripts/verify-bucket.sh || note_fail "bucket CAS"
else
  echo "SKIP bucket CAS verify (aws cli not installed)"
fi
echo "== alpine workload (host docker) =="
if command -v docker >/dev/null 2>&1 && [ -S /var/run/docker.sock ]; then
  docker run --rm alpine:latest echo "alpine workload ok" \
    || note_fail "alpine workload"
else
  echo "SKIP alpine workload (no host docker socket; use --docker-sock profile + verify-docker.sh)"
fi
if [ "$FAIL" -ne 0 ]; then
  echo "FAIL run-ubuntu: one or more checks failed" >&2
  exit 1
fi
echo "PASS run-ubuntu: seaweedfs + nestd up, health/metrics/cell/diagnose ok"
echo "stop with: $COMPOSE $PROFILE down"
