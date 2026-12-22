#!/usr/bin/env bash
# Separate larger test per subsystem: fresh Erlang process +
# fresh store dir + fresh ports for every row. Scale, stress,
# restart and corrupt checks live in test/nestd_sep_*_tests.erl.
# One command: bash scripts/test-separate.sh [name ...]
# Exit nonzero if any row FAILs. SeaweedFS row is SKIP (not
# PASS) when no bucket endpoint answers.
set -uo pipefail
cd "$(dirname "$0")/.."

command -v erl >/dev/null || { echo "FAIL erlang not found"; exit 2; }
echo "== compile =="
make escript >/tmp/nestd-sep-compile.log 2>&1 || { cat /tmp/nestd-sep-compile.log; echo "FAIL compile"; exit 1; }
erlc -o ebin test/nestd_sep_a_tests.erl test/nestd_sep_b_tests.erl \
  test/nestd_sep_c_tests.erl test/nestd_sep_d_tests.erl \
  >>/tmp/nestd-sep-compile.log 2>&1 || { cat /tmp/nestd-sep-compile.log; echo "FAIL test compile"; exit 1; }
echo "compile PASS"

# name module function
ROWS="
cell nestd_sep_a_tests run_cell
kv nestd_sep_a_tests run_kv
kv-fast nestd_sep_a_tests run_kv_fast
queue nestd_sep_a_tests run_queue
sql nestd_sep_a_tests run_sql
objects nestd_sep_b_tests run_objects
workflow nestd_sep_b_tests run_workflow
cron-alarm nestd_sep_b_tests run_cron
pubsub nestd_sep_b_tests run_pubsub
rpc nestd_sep_b_tests run_rpc
ws nestd_sep_b_tests run_ws
http-auth-rbac-tls nestd_sep_c_tests run_http
deploy-backup nestd_sep_c_tests run_deploy_backup
container-fake nestd_sep_c_tests run_container
fleet-cas-partition nestd_sep_c_tests run_fleet
config-secrets nestd_sep_c_tests run_config_secrets
cli-daemon-fast nestd_sep_d_tests run_cli
assets-multiapp nestd_sep_d_tests run_assets_multiapp
agent-workers nestd_sep_d_tests run_agent_workers
store-ltx-snap nestd_sep_d_tests run_store_ltx_snap
"

FILTER=" $* "
PASS=0; FAIL=0; SKIP=0; IDX=0
printf '%-22s %-6s %8s  %s\n' SUBSYSTEM RESULT MS DETAIL
while read -r name mod fun; do
  [ -n "$name" ] || continue
  if [ "$FILTER" != "  " ] && ! printf '%s' "$FILTER" | grep -q " $name "; then continue; fi
  IDX=$((IDX+1))
  STORE="$(mktemp -d /tmp/nestd-sep-${name}.XXXXXX)"
  LOG="$STORE.log"
  START=$(date +%s%3N)
  NESTD_STORE_DIR="$STORE/data" \
  NESTD_HTTP_PORT=$((19100+IDX*2)) NESTD_WS_PORT=$((19101+IDX*2)) \
  NESTD_BIND=127.0.0.1 NESTD_ALLOW_FAKE=1 \
  NESTD_OPERATOR_SECRET=sep-operator-secret-0123456789 \
  NESTD_DATA_TOKEN=sep-data-token-0123456789abcdef \
  NESTD_OPERATOR_TOKEN=sep-operator-token-0123456789ab \
  NESTD_ADMIN_TOKEN=sep-admin-token-0123456789abcdef \
  timeout 600 erl -noshell -pa ebin \
    -eval "case (catch $mod:$fun()) of ok -> halt(0); E -> io:format(\"SEP_FAIL ~p~n\",[E]), halt(1) end." \
    </dev/null >"$LOG" 2>&1
  RC=$?
  MS=$(( $(date +%s%3N) - START ))
  DETAIL="$(grep -E '^SEP_COUNT|PASS|checks' "$LOG" | tail -1)"
  if [ $RC -eq 0 ]; then
    PASS=$((PASS+1)); printf '%-22s %-6s %8s  %s\n' "$name" PASS "$MS" "$DETAIL"
    rm -rf "$STORE" "$LOG"
  else
    FAIL=$((FAIL+1)); printf '%-22s %-6s %8s  %s\n' "$name" FAIL "$MS" "log=$LOG store=$STORE"
    tail -30 "$LOG"
  fi
done <<EOF
$ROWS
EOF

# Real SeaweedFS bucket: only when endpoint answers.
if [ "$FILTER" = "  " ] || printf '%s' "$FILTER" | grep -q " seaweedfs "; then
  START=$(date +%s%3N)
  if curl -fsS -m 3 "${NESTD_BUCKET_ENDPOINT:-http://127.0.0.1:8333}/" >/dev/null 2>&1; then
    if bash scripts/verify-bucket.sh >/tmp/nestd-sep-seaweed.log 2>&1; then
      PASS=$((PASS+1)); printf '%-22s %-6s %8s  %s\n' seaweedfs PASS "$(( $(date +%s%3N)-START ))" "verify-bucket"
    else
      FAIL=$((FAIL+1)); printf '%-22s %-6s %8s  %s\n' seaweedfs FAIL "$(( $(date +%s%3N)-START ))" "log=/tmp/nestd-sep-seaweed.log"
      tail -20 /tmp/nestd-sep-seaweed.log
    fi
  else
    SKIP=$((SKIP+1)); printf '%-22s %-6s %8s  %s\n' seaweedfs SKIP 0 "no endpoint :8333 (run compose, rerun)"
  fi
fi

echo "SUMMARY PASS=$PASS FAIL=$FAIL SKIP=$SKIP"
[ "$FAIL" -eq 0 ]
