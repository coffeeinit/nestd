#!/usr/bin/env bash
# Test EVERY nestd CLI command + HTTP endpoint, one PASS/FAIL line
# per command with timing. Instead of running cmds by hand:
#   bash scripts/test-cmds.sh
# Env: NESTD_TEST_PORT (daemon http, default 18787),
#      NESTD_SKIP_BUILD=1 (reuse existing bin/nestd, CI use).
# Isolated: temp store dir, daemon on test ports, standalone CLI
# invocations on incrementing ports (each starts its own app).
set -u
cd "$(dirname "$0")/.."

PORT="${NESTD_TEST_PORT:-18787}"
WS_PORT=$((PORT + 1))
CLI_PORT=$((PORT + 10))
TMP="$(mktemp -d)"
export NESTD_STORE_DIR="$TMP/data"
: > "$TMP/empty.yml"
export NESTD_CONFIG="$TMP/empty.yml"
PASS=0; FAIL=0; LAST_OUT=""; DEV_PID=""

cleanup() {
  [ -n "$DEV_PID" ] && kill "$DEV_PID" 2>/dev/null
  rm -rf "$TMP"
}
trap cleanup EXIT

now_ms() { date +%s%3N; }

# run_case <name> <expected-substring|""> <cmd...>
run_case() {
  local name="$1" expect="$2"; shift 2
  local start end ms rc
  start=$(now_ms)
  LAST_OUT="$("$@" 2>&1)"; rc=$?
  end=$(now_ms); ms=$((end - start))
  if [ $rc -eq 0 ] && { [ -z "$expect" ] || printf '%s' "$LAST_OUT" | grep -qF "$expect"; }; then
    PASS=$((PASS + 1)); printf 'PASS %-28s %6s ms\n' "$name" "$ms"
  else
    FAIL=$((FAIL + 1)); printf 'FAIL %-28s %6s ms rc=%s\n' "$name" "$ms" "$rc"
    printf '%s\n' "$LAST_OUT" | sed 's/^/     /' | head -20
  fi
}

# Standalone CLI: own app instance -> own ports, shared temp store.
cli() {
  local p=$CLI_PORT; CLI_PORT=$((CLI_PORT + 2))
  env NESTD_HTTP_PORT=$p NESTD_WS_PORT=$((p + 1)) ./bin/nestd "$@"
}
# CLI client commands that talk HTTP to the running daemon.
cli_daemon() {
  env NESTD_HTTP_PORT=$PORT NESTD_WS_PORT=$WS_PORT ./bin/nestd "$@"
}
auth_hdr() { echo "Authorization: Bearer $(cat "$NESTD_STORE_DIR/operator.secret" 2>/dev/null)"; }
http_get()  { curl -sf -m 5 -H "$(auth_hdr)" "http://127.0.0.1:$PORT$1"; }
http_post() { curl -sf -m 5 -H "$(auth_hdr)" -X POST "http://127.0.0.1:$PORT$1" -d "$2"; }

if [ "${NESTD_SKIP_BUILD:-0}" != "1" ]; then
  echo "== build escript =="
  if ! make escript >"$TMP/build.log" 2>&1; then
    cat "$TMP/build.log"; echo "FAIL build"; exit 1
  fi
fi

echo "== daemon (dev) on :$PORT, store $NESTD_STORE_DIR =="
env NESTD_HTTP_PORT=$PORT NESTD_WS_PORT=$WS_PORT \
  ./bin/nestd dev >"$TMP/dev.log" 2>&1 &
DEV_PID=$!
DEV_OK=0
for _ in $(seq 1 50); do
  if curl -sf -m 2 "http://127.0.0.1:$PORT/health" >/dev/null 2>&1; then
    DEV_OK=1; break
  fi
  sleep 0.2
done
if [ $DEV_OK -eq 1 ]; then
  PASS=$((PASS + 1)); printf 'PASS %-28s %6s ms\n' "dev (daemon start)" "-"
else
  FAIL=$((FAIL + 1)); echo "FAIL dev (daemon start)"; cat "$TMP/dev.log"
fi

echo "== CLI: basics =="
run_case "help"           "usage: nestd" cli help
run_case "version"        "nestd 1.4.0"  cli version
run_case "diagnose"       "docker socket" cli diagnose
run_case "alarms"         ""             cli alarms

echo "== HTTP =="
run_case "http health"        '"status":"ok"' http_get /health
run_case "http well-known"    '"service":"nestd"' http_get /.well-known/nestd/health
run_case "http metrics"       "observer"      http_get /metrics
run_case "http cell message"  '"ok":true'     http_post /cell/agent/one/message '{"message":"hi"}'
run_case "http cell state"    '"count"'       http_get /cell/agent/one/state

echo "== CLI: cell =="
run_case "cell send"    '"ok":true' cli_daemon cell send agent one hello
run_case "cell list"    '"status":"ok"' cli_daemon cell list
run_case "cell inspect" '"count"'   cli_daemon cell inspect agent one
run_case "logs"         ""          cli logs agent one

echo "== CLI: deploy =="
mkdir -p "$TMP/app1" "$TMP/app2"
printf 'http_port: %s\n' "$PORT" > "$TMP/app1/nestd.yml"
printf 'http_port: %s\n' "$PORT" > "$TMP/app2/nestd.yml"
echo v1 > "$TMP/app1/app.txt"; echo v2 > "$TMP/app2/app.txt"
run_case "deploy <dir> gen1" ""          cli deploy "$TMP/app1"
run_case "deploy current"    "generation" cli deploy current
run_case "deploy <dir> gen2" ""          cli deploy "$TMP/app2"
run_case "deploy list"       ""          cli deploy list
run_case "deploy rollback"   ""          cli deploy rollback
run_case "deploy prune"      ""          cli deploy prune 1

echo "== CLI: kv =="
run_case "kv put"    ""       cli kv put ns1 key1 value1
run_case "kv get"    "value1" cli kv get ns1 key1
run_case "kv list"   "key1"   cli kv list ns1
run_case "kv delete" ""       cli kv delete ns1 key1

echo "== CLI: queue =="
run_case "queue push" "" cli_daemon queue push q1 hello-queue
run_case "queue pull" "hello-queue" cli_daemon queue pull q1
QID="$(printf '%s' "$LAST_OUT" | grep -o '[0-9]\+' | head -1)"
QTOK="$(printf '%s' "$LAST_OUT" | grep -oE '[0-9a-f]{32}' | head -1)"
run_case "queue ack"  "" cli_daemon queue ack q1 "${QID:-1}" "${QTOK:-bad}"
run_case "queue push2" "" cli_daemon queue push q1 second
run_case "queue pull2" "second" cli_daemon queue pull q1
QID2="$(printf '%s' "$LAST_OUT" | grep -o '[0-9]\+' | head -1)"
QTOK2="$(printf '%s' "$LAST_OUT" | grep -oE '[0-9a-f]{32}' | head -1)"
run_case "queue nack" "" cli_daemon queue nack q1 "${QID2:-2}" "${QTOK2:-bad}"
run_case "queue dlq"  "" cli_daemon queue dlq q1

echo "== CLI: sql =="
run_case "sql create-table" ""       cli sql create-table db1 users
run_case "sql insert"       ""       cli sql insert db1 users '{"name":"jana"}'
run_case "sql select"       "jana"   cli sql select db1 users
run_case "sql tables"       "users"  cli sql tables db1

echo "== CLI: object =="
run_case "object put"    ""          cli object put bucket1 key1 hello-object
run_case "object get"    "hello-object" cli object get bucket1 key1
run_case "object head"   ""          cli object head bucket1 key1
run_case "object list"   "key1"      cli object list bucket1
run_case "object delete" ""          cli object delete bucket1 key1

echo "== CLI: backup =="
run_case "backup"         "files" cli backup "$TMP/backup.snap"
run_case "backup restore" "files" cli backup restore "$TMP/backup.snap" "$TMP/restored"
run_case "backup files on disk" "" test -n "$(find "$TMP/restored" -type f -print -quit 2>/dev/null)"

echo "== CLI: daemon-client mode (operator API, no app start) =="
run_case "daemon version"    "nestd 1.4.0" cli_daemon version
run_case "daemon diagnose"   "docker socket" cli_daemon diagnose
run_case "daemon alarms"     ""            cli_daemon alarms
run_case "daemon kv put"     ""            cli_daemon kv put dns dkey dvalue
run_case "daemon kv get"     "dvalue"      cli_daemon kv get dns dkey
run_case "daemon kv list"    "dkey"        cli_daemon kv list dns
run_case "daemon queue push" ""            cli_daemon queue push dq hello-daemon
run_case "daemon queue pull" "hello-daemon" cli_daemon queue pull dq
run_case "daemon sql create" ""            cli_daemon sql create-table db2 users
run_case "daemon sql insert" ""            cli_daemon sql insert db2 users '{"name":"daemon"}'
run_case "daemon sql select" "daemon"      cli_daemon sql select db2 users
run_case "daemon object put" ""            cli_daemon object put dbkt k1 daemon-object
run_case "daemon object get" "daemon-object" cli_daemon object get dbkt k1
run_case "daemon deploy current" "generation" cli_daemon deploy current
run_case "daemon logs"       ""            cli_daemon logs agent one
run_case "fast kv get"       "dvalue"      env NESTD_HTTP_PORT=$PORT bash scripts/nestd-fast.sh kv get dns dkey
run_case "fast version"      "nestd 1.4.0" env NESTD_HTTP_PORT=$PORT bash scripts/nestd-fast.sh version

echo "== CLI: cell delete/gc =="
run_case "cell delete"    "" cli cell delete agent one
run_case "cell gc --dry-run" "" cli cell gc --dry-run

echo "== summary =="
echo "PASS $PASS  FAIL $FAIL  TOTAL $((PASS + FAIL))"
[ $FAIL -eq 0 ]
