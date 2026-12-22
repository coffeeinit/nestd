#!/bin/sh
# Verify spec/nestd.tla invariants.
# Prefers real TLC when java + tla2tools.jar are available
# ($TLA2TOOLS_JAR, spec/tla2tools.jar, or a `tlc` wrapper on PATH).
# Otherwise runs the exhaustive BFS explorer in
# src/nestd_model_check.erl (single cell at spec/nestd.cfg bounds +
# two cells with orthogonal inputs abstracted; broken transition
# variants must be detected). Exit 0 only if the check passes.
set -eu
cd "$(dirname "$0")/.."

JAR="${TLA2TOOLS_JAR:-}"
if [ -z "$JAR" ] && [ -f spec/tla2tools.jar ]; then
    JAR=spec/tla2tools.jar
fi

if [ -n "$JAR" ] && command -v java >/dev/null 2>&1; then
    case "$JAR" in
        /*) ;;
        *) JAR="$(pwd)/$JAR" ;;
    esac
    echo "verify-tla: running TLC ($JAR) on spec/nestd.tla"
    (cd spec && java -jar "$JAR" -config nestd.cfg nestd.tla)
    echo "verify-tla: TLC PASS"
    exit 0
fi

if command -v tlc >/dev/null 2>&1; then
    echo "verify-tla: running tlc on spec/nestd.tla"
    (cd spec && tlc -config nestd.cfg nestd.tla)
    echo "verify-tla: TLC PASS"
    exit 0
fi

if ! command -v erlc >/dev/null 2>&1 || ! command -v erl >/dev/null 2>&1; then
    echo "verify-tla: no TLC (java+tla2tools.jar) and no Erlang; cannot check" >&2
    exit 2
fi

echo "verify-tla: no TLC found, running nestd_model_check BFS explorer"
EBIN="$(mktemp -d)"
trap 'rm -rf "$EBIN"' EXIT
erlc -o "$EBIN" src/nestd_model_check.erl
erl -noshell -pa "$EBIN" -eval '
    case nestd_model_check:check() of
        {ok, Stats} ->
            io:format("model check PASS: ~p states, ~p transitions, "
                      "invariants ~p~n",
                      [maps:get(states, Stats),
                       maps:get(transitions, Stats),
                       maps:get(invariants, Stats)]);
        {error, Reason} ->
            io:format("model check FAIL: ~p~n", [Reason]), halt(1)
    end,
    Variants = [broken_release, broken_owner, broken_epoch,
                broken_hibernate],
    [case nestd_model_check:check(#{variant => V}) of
         {error, {invariant_violation, Name, Trace}} ->
             io:format("broken variant ~p detected: ~p "
                       "(trace ~p steps)~n", [V, Name, length(Trace)]);
         Other ->
             io:format("broken variant ~p NOT detected: ~p~n",
                       [V, Other]), halt(1)
     end || V <- Variants],
    io:format("verify-tla: PASS (bounded BFS; run TLC for the "
              "TLA+ spec itself)~n"),
    halt(0).'
