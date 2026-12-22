#!/usr/bin/env bash
# 1.1-era data shapes -> 1.3: legacy queue snapshot, legacy secret AAD
# (covered in slicea tests), plain cell/KV/SQL files readable.
set -eu; cd "$(dirname "$0")/.."
make compile >/dev/null
erlc -o ebin test/nestd_slicea_tests.erl test/nestd_v12_tests.erl
erl -noshell -pa ebin -eval 'ok=nestd_slicea_tests:run(), io:format("PASS upgrade compat (legacy queue/secret)~n"), halt(0).'
