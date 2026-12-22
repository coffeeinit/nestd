#!/usr/bin/env bash
# Slice B chaos/fuzz check for nestd v1.2.1.
#
#   bash scripts/chaos-check.sh
#
# What it proves (evidence, not proof):
#   1. src compiles warning-free (-Wall).
#   2. test/nestd_v12_tests.erl passes: kill-9 during writes
#      (subprocess, acked-prefix + no torn values), disk-full
#      (RLIMIT_FSIZE) + corrupt recovery (typed errors, no
#      resurrection), concurrent CAS/queue/SQL stress, HTTP/WS
#      fuzz corpus (malformed input, no crash/hang, daemon pid
#      unchanged), config/env matrix.
#   3. Boot matrix in fresh subprocesses: bad port/config/bind/
#      feature values fail boot with a typed error and nonzero
#      exit; a good config boots and answers /health.
#
# The build is a snapshot copy in a temp dir, so concurrent
# edits in the working tree cannot tear a compile. Set
# CHAOS_KEEP=1 to keep the temp dir for inspection.
set -euo pipefail
cd "$(dirname "$0")/.."
ROOT="$(pwd)"

if ! command -v erl >/dev/null 2>&1 || ! command -v erlc >/dev/null 2>&1; then
    echo "FAIL chaos-check: erlang not found (Ubuntu: sudo apt-get install -y erlang)" >&2
    exit 2
fi
echo "== chaos-check: $(erl -noshell -eval 'io:format("OTP ~s",[erlang:system_info(otp_release)]), halt().') =="

TMP="$(mktemp -d /tmp/nestd-chaos.XXXXXX)"
cleanup() {
    if [ "${CHAOS_KEEP:-0}" = "1" ]; then
        echo "chaos-check: kept $TMP"
    else
        rm -rf "$TMP"
    fi
}
trap cleanup EXIT
mkdir -p "$TMP/src" "$TMP/test" "$TMP/ebin"
cp "$ROOT"/src/*.erl "$TMP/src/"
cp "$ROOT/src/nestd.app.src" "$TMP/ebin/nestd.app"
cp "$ROOT/test/nestd_v12_tests.erl" "$TMP/test/"

echo "== compile src (-Wall, warnings fail) =="
if ! erlc -Wall -o "$TMP/ebin" "$TMP"/src/*.erl >"$TMP/compile.log" 2>&1; then
    cat "$TMP/compile.log" >&2
    echo "FAIL chaos-check: src compile" >&2
    exit 1
fi
if grep -q "Warning" "$TMP/compile.log"; then
    cat "$TMP/compile.log" >&2
    echo "FAIL chaos-check: src compile warnings" >&2
    exit 1
fi
erlc -o "$TMP/ebin" "$TMP/test/nestd_v12_tests.erl" >"$TMP/test-compile.log" 2>&1

echo "== v12 chaos/fuzz suite =="
timeout 300 erl -noshell -pa "$TMP/ebin" \
    -eval 'case nestd_v12_tests:run() of ok -> halt(0); E -> io:format("FAIL ~p~n",[E]), halt(1) end.'

echo "== boot matrix (subprocess) =="
export NESTD_OPERATOR_SECRET="chaos-operator-secret-0123456789"
export NESTD_DATA_TOKEN="chaos-data-token-0123456789abcdef"
unset NESTD_CONFIG NESTD_BIND NESTD_HTTP_PORT NESTD_WS_PORT \
      NESTD_FEATURE_PG NESTD_OPERATOR_AUTH NESTD_DATA_AUTH || true

boot_eval='case application:ensure_all_started(nestd) of {ok,_} -> io:format("BOOT_OK~n"), halt(0); E -> io:format("BOOT_ERROR ~p~n",[E]), halt(3) end.'

expect_boot_fail() {
    local name="$1" needle="$2"; shift 2
    local out rc
    set +e
    out="$(env "$@" timeout 30 erl -noshell -pa "$TMP/ebin" \
              -eval "$boot_eval" 2>&1)"
    rc=$?
    set -e
    if [ "$rc" -eq 0 ] || ! printf '%s' "$out" | grep -q "$needle"; then
        echo "FAIL boot matrix: $name (rc=$rc)" >&2
        printf '%s\n' "$out" >&2
        exit 1
    fi
    echo "ok boot fails: $name"
}

printf 'http_port: 18971\nws_port: 18971\n' > "$TMP/conflict.yml"
printf 'http_port 18971\n' > "$TMP/malformed.yml"
printf 'features:\n  pg: banana\n' > "$TMP/feature.yml"

expect_boot_fail "env http port too big" "invalid_env_value" \
    NESTD_HTTP_PORT=99999 NESTD_STORE_DIR="$TMP/boot-store"
expect_boot_fail "env http port text" "invalid_env_value" \
    NESTD_HTTP_PORT=abc NESTD_STORE_DIR="$TMP/boot-store"
expect_boot_fail "missing config file" "config_read" \
    NESTD_CONFIG="$TMP/nope.yml" NESTD_STORE_DIR="$TMP/boot-store"
expect_boot_fail "malformed config" "malformed_config" \
    NESTD_CONFIG="$TMP/malformed.yml" NESTD_STORE_DIR="$TMP/boot-store"
expect_boot_fail "http=ws port conflict" "port_conflict" \
    NESTD_CONFIG="$TMP/conflict.yml" NESTD_STORE_DIR="$TMP/boot-store"
expect_boot_fail "feature banana in config" "invalid_config_value" \
    NESTD_CONFIG="$TMP/feature.yml" NESTD_STORE_DIR="$TMP/boot-store"
expect_boot_fail "feature banana in env" "invalid_env_value" \
    NESTD_FEATURE_PG=banana NESTD_STORE_DIR="$TMP/boot-store"
expect_boot_fail "bad bind" "invalid_env_value" \
    NESTD_BIND=not-an-ip NESTD_STORE_DIR="$TMP/boot-store"

echo "== good boot + health (subprocess) =="
cat > "$TMP/good.yml" <<EOF
http_port: 18971
ws_port: 18972
store_dir: $TMP/boot-store
EOF
timeout 30 erl -noshell -pa "$TMP/ebin" \
    -eval 'os:putenv("NESTD_CONFIG", "'"$TMP"'/good.yml"),
           {ok,_} = application:ensure_all_started(nestd),
           {ok,S} = gen_tcp:connect("127.0.0.1", 18971,
                                    [binary,{active,false}]),
           ok = gen_tcp:send(S, <<"GET /health HTTP/1.1\r\n"
                                  "Host: x\r\n\r\n">>),
           {ok,Resp} = gen_tcp:recv(S, 0, 5000),
           true = binary:match(Resp, <<"200">>) =/= nomatch,
           io:format("BOOT_OK health 200~n"), halt(0).'

echo "PASS chaos-check: compile clean, v12 suite, boot matrix"
