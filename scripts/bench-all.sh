#!/usr/bin/env bash
# Benchmark everything, instead of timing cmds by hand:
#   bash scripts/bench-all.sh
# Runs `make bench` (core table -> BENCHMARK.md), then times each
# CLI command + HTTP endpoint (median of BENCH_RUNS, default 3;
# state-changing one-shot cmds run once), plus Docker/SeaweedFS when
# available. Writes BENCHMARK-CMDS.md and prints the table.
set -uo pipefail
cd "$(dirname "$0")/.."

RUNS="${BENCH_RUNS:-3}"
PORT="${NESTD_TEST_PORT:-18787}"
WS_PORT=$((PORT + 1))
CLI_PORT=$((PORT + 10))
TMP="$(mktemp -d)"
OUT="BENCHMARK-CMDS.md"
DEV_PID=""

cleanup() {
  [ -n "$DEV_PID" ] && kill "$DEV_PID" 2>/dev/null
  rm -rf "$TMP"
}
trap cleanup EXIT

echo "== make bench (core) =="
if ! make bench >"$TMP/bench.log" 2>&1; then
  cat "$TMP/bench.log"; echo "FAIL make bench"; exit 1
fi
tail -20 "$TMP/bench.log"

# Isolated store for per-command timing (after core bench, so
# bench data does not inflate backup/restore timings).
export NESTD_STORE_DIR="$TMP/data"
: > "$TMP/empty.yml"
export NESTD_CONFIG="$TMP/empty.yml"
export NESTD_OPERATOR_SECRET="bench-operator-secret-0123456789"
export NESTD_DATA_TOKEN="bench-data-token-0123456789abcdef"

if [ "${NESTD_SKIP_BUILD:-0}" != "1" ]; then
  make escript >"$TMP/build.log" 2>&1 || { cat "$TMP/build.log"; exit 1; }
fi

env NESTD_HTTP_PORT=$PORT NESTD_WS_PORT=$WS_PORT \
  ./bin/nestd dev >"$TMP/dev.log" 2>&1 &
DEV_PID=$!
for _ in $(seq 1 50); do
  curl -sf -m 2 "http://127.0.0.1:$PORT/health" >/dev/null 2>&1 && break
  sleep 0.2
done

cli() {
  local p=$CLI_PORT; CLI_PORT=$((CLI_PORT + 2))
  env NESTD_HTTP_PORT=$p NESTD_WS_PORT=$((p + 1)) ./bin/nestd "$@"
}
cli_daemon() {
  env NESTD_HTTP_PORT=$PORT NESTD_WS_PORT=$WS_PORT ./bin/nestd "$@"
}

ROWS=""
# bench_cmd <label> <runs> <cmd...>
bench_cmd() {
  local label="$1" runs="$2"; shift 2
  local times="" i start end rc=0 median status
  for i in $(seq 1 "$runs"); do
    start=$(date +%s%3N)
    "$@" >/dev/null 2>&1; rc=$?
    end=$(date +%s%3N)
    times="$times $((end - start))"
  done
  median=$(printf '%s\n' $times | sort -n | \
           awk -v n="$runs" 'NR==int((n+1)/2){print}')
  [ $rc -eq 0 ] && status=ok || status="rc=$rc"
  printf '%-28s median %6s ms  runs=%s %s\n' "$label" "$median" "$runs" "$status"
  ROWS="${ROWS}| $label | $median | $runs | $status |
"
}
skip_row() {
  printf '%-28s SKIP (%s)\n' "$1" "$2"
  ROWS="${ROWS}| $1 | - | 0 | skip: $2 |
"
}

echo "== per-command latency (median of $RUNS) =="
bench_cmd "help"          "$RUNS" cli help
bench_cmd "version"       "$RUNS" cli version
bench_cmd "diagnose (daemon)" "$RUNS" cli_daemon diagnose
bench_cmd "alarms (daemon)" "$RUNS" cli_daemon alarms
bench_cmd "http health"   "$RUNS" curl -sf -m 5 "http://127.0.0.1:$PORT/health"
bench_cmd "http metrics"  "$RUNS" curl -sf -m 5 -H "Authorization: Bearer $NESTD_DATA_TOKEN" "http://127.0.0.1:$PORT/metrics"
bench_cmd "http cell message" "$RUNS" curl -sf -m 5 -H "Authorization: Bearer $NESTD_DATA_TOKEN" -X POST \
  "http://127.0.0.1:$PORT/cell/agent/bench/message" -d '{"message":"hi"}'
bench_cmd "http cell state" "$RUNS" curl -sf -m 5 -H "Authorization: Bearer $NESTD_DATA_TOKEN" \
  "http://127.0.0.1:$PORT/cell/agent/bench/state"
bench_cmd "cell send"     "$RUNS" cli_daemon cell send agent bench hello
bench_cmd "cell list"     "$RUNS" cli_daemon cell list
bench_cmd "cell inspect"  "$RUNS" cli_daemon cell inspect agent bench
bench_cmd "logs (daemon)" "$RUNS" cli_daemon logs agent bench
mkdir -p "$TMP/app"; printf 'http_port: %s\n' "$PORT" > "$TMP/app/nestd.yml"
bench_cmd "deploy <dir> gen1" 1 cli deploy "$TMP/app"
bench_cmd "deploy <dir> gen2" 1 cli deploy "$TMP/app"
bench_cmd "deploy current (daemon)" "$RUNS" cli_daemon deploy current
bench_cmd "deploy list (daemon)" "$RUNS" cli_daemon deploy list
bench_cmd "deploy rollback" 1 cli deploy rollback
bench_cmd "deploy prune"  1 cli deploy prune 1
bench_cmd "kv put (daemon)" "$RUNS" cli_daemon kv put bench key value
bench_cmd "kv get (daemon)" "$RUNS" cli_daemon kv get bench key
bench_cmd "kv list (daemon)" "$RUNS" cli_daemon kv list bench
bench_cmd "kv delete"     1 cli_daemon kv delete bench key
bench_cmd "queue push (daemon)" "$RUNS" cli_daemon queue push benchq msg
bench_cmd "queue pull (daemon)" "$RUNS" cli_daemon queue pull benchq
queue_ack_bench() { local out id tok; out=$(cli_daemon queue pull benchq); id=$(printf '%s' "$out" | grep -o '[0-9]\+' | head -1); tok=$(printf '%s' "$out" | grep -oE '[0-9a-f]{32}' | head -1); cli_daemon queue ack benchq "$id" "$tok"; }
queue_nack_bench() { cli_daemon queue push benchq nackmsg >/dev/null; local out id tok; out=$(cli_daemon queue pull benchq); id=$(printf '%s' "$out" | grep -o '[0-9]\+' | head -1); tok=$(printf '%s' "$out" | grep -oE '[0-9a-f]{32}' | head -1); cli_daemon queue nack benchq "$id" "$tok"; }
bench_cmd "queue ack"     1 queue_ack_bench
bench_cmd "queue nack"    1 queue_nack_bench
bench_cmd "queue dlq (daemon)" "$RUNS" cli_daemon queue dlq benchq
bench_cmd "sql create-table" 1 cli sql create-table benchdb t
bench_cmd "sql insert (daemon)" "$RUNS" cli_daemon sql insert benchdb t '{"name":"x"}'
bench_cmd "sql select (daemon)" "$RUNS" cli_daemon sql select benchdb t
bench_cmd "sql tables (daemon)" "$RUNS" cli_daemon sql tables benchdb
bench_cmd "object put (daemon)" "$RUNS" cli_daemon object put benchb key text
bench_cmd "object get (daemon)" "$RUNS" cli_daemon object get benchb key
bench_cmd "object head (daemon)" "$RUNS" cli_daemon object head benchb key
bench_cmd "object list (daemon)" "$RUNS" cli_daemon object list benchb
bench_cmd "object delete" 1 cli object delete benchb key
bench_cmd "backup"        1 cli backup "$TMP/backup.snap"
bench_cmd "backup restore" 1 cli backup restore "$TMP/backup.snap" "$TMP/restored"
bench_cmd "cell delete"   1 cli cell delete agent bench
bench_cmd "cell gc (daemon)" "$RUNS" cli_daemon cell gc --dry-run
bench_cmd "cell list (fast.sh)" "$RUNS" env NESTD_HTTP_PORT=$PORT bash scripts/nestd-fast.sh cell list
bench_cmd "version (fast.sh)" "$RUNS" env NESTD_HTTP_PORT=$PORT bash scripts/nestd-fast.sh version

echo "== docker / seaweedfs (if available) =="
if command -v docker >/dev/null && docker info >/dev/null 2>&1; then
  bench_cmd "docker info" "$RUNS" docker info
  if docker image inspect alpine >/dev/null 2>&1; then
    bench_cmd "docker run alpine echo" "$RUNS" \
      docker run --rm alpine echo nestd-bench
  else
    skip_row "docker run alpine echo" "alpine image not present"
  fi
else
  skip_row "docker" "daemon not available"
fi
if curl -s -m 2 "http://127.0.0.1:8333/" >/dev/null 2>&1; then
  bench_cmd "seaweedfs s3 root" "$RUNS" \
    curl -s -m 5 "http://127.0.0.1:8333/"
else
  skip_row "seaweedfs s3 root" "not reachable on :8333"
fi

{
  echo "# Nestd per-command benchmark"
  echo
  echo "Host: $(uname -srm), OTP $(erl -noshell -eval 'io:format("~s",[erlang:system_info(otp_release)]),halt().' 2>/dev/null), date $(date -u +%FT%TZ)."
  echo "Daemon cmds run via operator API (VM boot only, no app"
  echo "start); standalone cmds start their own app. HTTP timings"
  echo "are against the running daemon. Core table: BENCHMARK.md."
  echo
  echo "| command | median ms | runs | status |"
  echo "|---|---:|---:|---|"
  printf '%s' "$ROWS"
} > "$OUT"
echo "wrote $OUT"
cat "$OUT"
