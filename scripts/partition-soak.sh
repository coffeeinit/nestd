#!/usr/bin/env bash
# Local partition proof: 3 peer nodes, owner killed (partition),
# survivor takeover epoch+1, acked writes present. Scale via env.
set -eu; cd "$(dirname "$0")/.."
NESTD_SOAK_CELLS="${NESTD_SOAK_CELLS:-1000}" NESTD_SOAK_WS="${NESTD_SOAK_WS:-100}" bash scripts/fleet-soak.sh
echo "PASS partition soak (local peers; multi-host = run same script per host with shared bucket)"
