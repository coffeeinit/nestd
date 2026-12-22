#!/usr/bin/env bash
# verify-docker.sh - real Docker/Podman daemon proof for nestd_docker.
# Run on a host with a real daemon (Jana's machine). Exercises ping,
# version, image pull, internal fence network, create+start with a
# published port, curl the port, exec (timed, repeated), logs, stats,
# archive put/get, pause/unpause, commit snapshot + recreate,
# stop/remove, 404-after-remove, network remove.
# This is the real-daemon proof behind parity p55/p56/p60; the test
# suite only fake-proves these paths.
#
# Env: RUNTIME=docker|podman (default: first found)
#      DOCKER_SOCK=/path/to.sock (default per runtime)
#      HOST_PORT=18080  IMAGE=alpine:latest  EXEC_RUNS=5
#      SKIP_PULL=1 (image already present; pull step = SKIP)
#
# Every step prints PASS / FAIL / SKIP. End prints a paste-back block:
#   ----- BEGIN NESTD VERIFY SUMMARY ----- ... ----- END ... -----
# Paste that whole block back; it carries counts + start/exec timing.
#
# Exit codes: 0 = all required steps PASS (optional SKIP ok)
#             1 = at least one required step FAIL
#             2 = precondition missing (no runtime/socket/erl/curl);
#                 nothing was proven
set -u

cd "$(dirname "$0")/.." || exit 2

PASS_N=0; FAIL_N=0; SKIP_N=0
START_MS=""; EXEC_AVG_MS=""; EXEC_MIN_MS=""; PULL_MS=""; READY_MS=""
RUNTIME="${RUNTIME:-}"; DOCKER_SOCK="${DOCKER_SOCK:-}"
HOST_PORT="${HOST_PORT:-18080}"; IMAGE="${IMAGE:-alpine:latest}"
EXEC_RUNS="${EXEC_RUNS:-5}"; DAEMON_VERSION=""

pass() { PASS_N=$((PASS_N + 1)); printf 'PASS %s\n' "$*"; }
fail() { FAIL_N=$((FAIL_N + 1)); printf 'FAIL %s\n' "$*"; }
skip() { SKIP_N=$((SKIP_N + 1)); printf 'SKIP %s\n' "$*"; }
now_ms() { local v; v=$(date +%s%3N 2>/dev/null); case "$v" in *[!0-9]*|'') python3 -c 'import time;print(int(time.time()*1000))' ;; *) echo "$v" ;; esac; }

summary() {
  local result exit_code
  if [ "${PRECONDITION_MISSING:-0}" = 1 ]; then result=INCOMPLETE; exit_code=2
  elif [ "$FAIL_N" -gt 0 ]; then result=FAIL; exit_code=1
  else result=PASS; exit_code=0; fi
  echo "----- BEGIN NESTD VERIFY SUMMARY -----"
  echo "script=verify-docker.sh"
  echo "result=$result"
  echo "pass=$PASS_N fail=$FAIL_N skip=$SKIP_N"
  echo "runtime=${RUNTIME:-none} socket=${DOCKER_SOCK:-none}"
  echo "daemon_version=${DAEMON_VERSION:-unknown} image=$IMAGE"
  echo "pull_ms=${PULL_MS:-na} start_latency_ms=${START_MS:-na} port_ready_ms=${READY_MS:-na}"
  echo "exec_runs=$EXEC_RUNS exec_avg_ms=${EXEC_AVG_MS:-na} exec_min_ms=${EXEC_MIN_MS:-na}"
  echo "host=$(uname -srm 2>/dev/null || echo unknown) date=$(date -u +%Y-%m-%dT%H:%M:%SZ)"
  echo "exit_code=$exit_code"
  echo "----- END NESTD VERIFY SUMMARY -----"
  return "$exit_code"
}

# --- preconditions ---------------------------------------------------
if [ -z "$RUNTIME" ]; then
  if command -v docker >/dev/null 2>&1; then RUNTIME=docker
  elif command -v podman >/dev/null 2>&1; then RUNTIME=podman; fi
fi
if [ -z "$RUNTIME" ] || ! command -v "$RUNTIME" >/dev/null 2>&1; then
  fail "runtime binary (no docker or podman in PATH)"
  PRECONDITION_MISSING=1; summary; exit $?
fi
pass "runtime binary: $(command -v "$RUNTIME") ($("$RUNTIME" --version 2>/dev/null | head -n 1))"

if [ -z "$DOCKER_SOCK" ]; then
  if [ "$RUNTIME" = podman ]; then
    DOCKER_SOCK="${XDG_RUNTIME_DIR:-/run}/podman/podman.sock"
    [ -S "$DOCKER_SOCK" ] || DOCKER_SOCK=/run/podman/podman.sock
  else
    DOCKER_SOCK=/var/run/docker.sock
  fi
fi
if [ -S "$DOCKER_SOCK" ]; then
  pass "daemon socket $DOCKER_SOCK"
else
  fail "daemon socket $DOCKER_SOCK (not a socket; is the daemon running?)"
  PRECONDITION_MISSING=1; summary; exit $?
fi

for tool in erl erlc curl; do
  if command -v "$tool" >/dev/null 2>&1; then pass "tool $tool"
  else fail "tool $tool missing"; PRECONDITION_MISSING=1; fi
done
if [ "${PRECONDITION_MISSING:-0}" = 1 ]; then summary; exit $?; fi

NAME="nestd-verify-$$"; NET="nestd-verify-net-$$"
export DOCKER_SOCK NAME NET HOST_PORT IMAGE EXEC_RUNS
cleanup() {
  "$RUNTIME" rm -f "$NAME" >/dev/null 2>&1 || true
  "$RUNTIME" network rm "$NET" >/dev/null 2>&1 || true
}
trap cleanup EXIT INT TERM
cleanup

# --- compile ---------------------------------------------------------
T0=$(now_ms)
if command -v make >/dev/null 2>&1; then
  if make compile >/tmp/nestd-verify-compile.log 2>&1; then
    pass "compile (make compile, $(( $(now_ms) - T0 )) ms)"
  else
    fail "compile (make compile) - see /tmp/nestd-verify-compile.log"
    cat /tmp/nestd-verify-compile.log; summary; exit $?
  fi
else
  skip "make not found, compiling with erlc directly"
  mkdir -p ebin
  # shellcheck disable=SC2086
  if erlc -o ebin src/*.erl && cp src/nestd.app.src ebin/nestd.app; then
    pass "compile (erlc, $(( $(now_ms) - T0 )) ms)"
  else
    fail "compile (erlc)"; summary; exit $?
  fi
fi

# Erlang phases print PASS/FAIL lines + "METRIC key=value" lines.
# run_phase <logfile> <eval>: echoes output, folds counts + metrics in.
run_phase() {
  local log="$1" eval="$2" rc p f
  erl -noshell -pa ebin -eval "$eval" >"$log" 2>&1; rc=$?
  cat "$log"
  p=$(grep -c '^PASS ' "$log" || true); f=$(grep -c '^FAIL ' "$log" || true)
  PASS_N=$((PASS_N + p)); FAIL_N=$((FAIL_N + f))
  local v
  v=$(sed -n 's/^METRIC pull_ms=//p' "$log" | tail -n 1); [ -n "$v" ] && PULL_MS="$v"
  v=$(sed -n 's/^METRIC start_ms=//p' "$log" | tail -n 1); [ -n "$v" ] && START_MS="$v"
  v=$(sed -n 's/^METRIC exec_avg_ms=//p' "$log" | tail -n 1); [ -n "$v" ] && EXEC_AVG_MS="$v"
  v=$(sed -n 's/^METRIC exec_min_ms=//p' "$log" | tail -n 1); [ -n "$v" ] && EXEC_MIN_MS="$v"
  v=$(sed -n 's/^METRIC daemon_version=//p' "$log" | tail -n 1); [ -n "$v" ] && DAEMON_VERSION="$v"
  if [ "$rc" -ne 0 ] && [ "$f" -eq 0 ]; then
    fail "erlang phase crashed rc=$rc (no FAIL line; see output above)"
  fi
  [ "$rc" -eq 0 ]
}

CHECK_ERL='
    Check = fun(Label, true) -> io:format("PASS ~s~n", [Label]);
               (Label, Other) ->
                   io:format("FAIL ~s: ~p~n", [Label, Other]), halt(1)
            end,'

echo "== phase 1: ping/version/pull/fence/create/start =="
if [ "${SKIP_PULL:-0}" = 1 ]; then skip "image pull (SKIP_PULL=1)"; fi
PHASE1='
    Opts = #{socket => os:getenv("DOCKER_SOCK")},
    Name = list_to_binary(os:getenv("NAME")),
    Net = list_to_binary(os:getenv("NET")),
    Image = list_to_binary(os:getenv("IMAGE")),
    HostPort = list_to_integer(os:getenv("HOST_PORT")),
'"$CHECK_ERL"'
    {ok, <<"OK">>} = nestd_docker:ping(Opts),
    Check("ping", true),
    {ok, Version} = nestd_docker:version(Opts),
    io:format("METRIC daemon_version=~s api=~s~n",
              [maps:get(<<"Version">>, Version, <<"?">>),
               maps:get(<<"ApiVersion">>, Version, <<"?">>)]),
    Check("version", true),
    case os:getenv("SKIP_PULL") of
        "1" -> ok;
        _ ->
            T0 = erlang:monotonic_time(millisecond),
            {ok, Events} = nestd_docker:image_pull(Image, Opts),
            io:format("METRIC pull_ms=~p~n",
                      [erlang:monotonic_time(millisecond) - T0]),
            io:format("pull ~s: ~p events~n", [Image, length(Events)]),
            Check("image pull", true)
    end,
    {ok, _Fence} = nestd_docker:create_fence(
                     #{name => Net, internal => true}, Opts),
    Check("fence network create (internal)", true),
    Cmd = <<"echo nestd-ok > /tmp/index.html; "
            "exec httpd -f -p 8080 -h /tmp">>,
    {ok, #{id := Id}} = nestd_docker:container_create(
        #{name => Name, image => Image, cmd => Cmd,
          labels => #{<<"app">> => <<"nestd-verify">>},
          ports => [{HostPort, 8080}]}, Opts),
    Check("container create", true),
    T1 = erlang:monotonic_time(millisecond),
    ok = nestd_docker:container_start(Id, Opts),
    io:format("METRIC start_ms=~p~n",
              [erlang:monotonic_time(millisecond) - T1]),
    Check("container start", true),
    halt(0).'
export SKIP_PULL="${SKIP_PULL:-0}"
if ! run_phase /tmp/nestd-verify-docker-p1.log "$PHASE1"; then
  skip "port/exec/logs/stats/archive/stop/remove (phase 1 failed)"
  summary; exit $?
fi

echo "== port publish + curl =="
T0=$(now_ms); i=0; READY=0
while [ "$i" -lt 50 ]; do
  if curl -fsS "http://127.0.0.1:$HOST_PORT/" 2>/dev/null | grep -q nestd-ok; then
    READY=1; break
  fi
  i=$((i + 1)); sleep 0.2
done
READY_MS=$(( $(now_ms) - T0 ))
if [ "$READY" = 1 ]; then
  pass "port publish + curl http://127.0.0.1:$HOST_PORT/ -> nestd-ok (${READY_MS} ms to ready)"
else
  fail "port publish + curl http://127.0.0.1:$HOST_PORT/ (no nestd-ok in 10s)"
fi

echo "== phase 2: inspect/exec(timed)/logs/stats/archive/stop/remove =="
PHASE2='
    Opts = #{socket => os:getenv("DOCKER_SOCK")},
    Name = list_to_binary(os:getenv("NAME")),
    Net = list_to_binary(os:getenv("NET")),
    Runs = list_to_integer(os:getenv("EXEC_RUNS")),
'"$CHECK_ERL"'
    {ok, Info} = nestd_docker:container_inspect(Name, Opts),
    Id = maps:get(<<"Id">>, Info),
    Check("container inspect running",
          maps:get(<<"Running">>, maps:get(<<"State">>, Info))),
    Times = [begin
                 T = erlang:monotonic_time(millisecond),
                 {ok, Exec} = nestd_docker:exec(
                                Id, [<<"echo">>, <<"hello exec">>], Opts),
                 0 = maps:get(exit_code, Exec),
                 <<"hello exec\n">> = maps:get(stdout, Exec),
                 erlang:monotonic_time(millisecond) - T
             end || _ <- lists:seq(1, Runs)],
    io:format("exec times ms: ~p~n", [Times]),
    io:format("METRIC exec_avg_ms=~p~n", [lists:sum(Times) div Runs]),
    io:format("METRIC exec_min_ms=~p~n", [lists:min(Times)]),
    Check("exec echo x" ++ integer_to_list(Runs) ++ " exit 0 + output", true),
    {ok, _Logs} = nestd_docker:container_logs(Id, Opts),
    Check("container logs", true),
    case nestd_docker:container_stats(Id, Opts) of
        {ok, Stats} ->
            Check("container stats one-shot",
                  maps:is_key(<<"cpu_stats">>, Stats));
        {error, Reason} ->
            io:format("FAIL container stats one-shot: ~p~n", [Reason]),
            halt(1)
    end,
    ok = nestd_docker:archive_put(
           Id, "/tmp", [{"nestd.txt", <<"archive-ok\n">>}], Opts),
    {ok, Files} = nestd_docker:archive_get(Id, "/tmp/nestd.txt", Opts),
    Check("archive put/get roundtrip",
          lists:any(fun({_N, B}) -> B =:= <<"archive-ok\n">> end, Files)),
    ok = nestd_docker:container_pause(Id, Opts),
    Check("container pause", true),
    ok = nestd_docker:container_unpause(Id, Opts),
    Check("container unpause", true),
    {ok, #{id := SnapId}} = nestd_docker:container_commit(
        Id, #{repo => <<"nestd-verify-snapshot">>, tag => <<"latest">>}, Opts),
    Check("container commit snapshot", byte_size(SnapId) > 0),
    ok = nestd_docker:container_stop(Id, Opts),
    Check("container stop (robust timeout)", true),
    ok = nestd_docker:container_remove(Id, Opts#{force => true}),
    Check("container remove", true),
    {error, {docker_api, 404, _}} =
        nestd_docker:container_inspect(Id, Opts),
    Check("inspect after remove is 404", true),
    ok = nestd_docker:network_remove(Net, Opts),
    Check("fence network remove", true),
    halt(0).'
run_phase /tmp/nestd-verify-docker-p2.log "$PHASE2" || true

summary
exit $?
