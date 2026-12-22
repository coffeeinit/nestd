#!/usr/bin/env bash
# Fleet soak: 3 nodes, 10k cells, WS load, kill owner, takeover.
# Bucket: set NESTD_BUCKET_ENDPOINT (+BUCKET/ACCESS/SECRET) for
# SeaweedFS; unset = shared local store (labelled in output).
# Scale: NESTD_SOAK_CELLS=10000 NESTD_SOAK_WS=2000
set -eu
cd "$(dirname "$0")/.."
make compile >/dev/null
erlc -o ebin bench/fleet_soak.erl
exec erl -noshell -pa ebin -eval 'ok = fleet_soak:run(), halt(0).'
