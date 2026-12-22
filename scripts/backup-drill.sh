#!/usr/bin/env bash
set -eu; cd "$(dirname "$0")/.."
TMP=$(mktemp -d); trap 'rm -rf "$TMP"' EXIT
make escript >/dev/null
export NESTD_STORE_DIR="$TMP/data" NESTD_HTTP_PORT=18797 NESTD_WS_PORT=18798
./bin/nestd kv put drill k drill-value >/dev/null
./bin/nestd backup "$TMP/backup.snap" >/dev/null
./bin/nestd backup restore "$TMP/backup.snap" "$TMP/restored" >/dev/null
test -n "$(find "$TMP/restored" -type f -print -quit)"
grep -rq "drill-value" "$TMP/restored"
echo "PASS backup/restore drill"
