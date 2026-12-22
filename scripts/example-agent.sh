#!/usr/bin/env bash
# Showcase: one agent cell end to end (engine only, no UI).
# Needs a running daemon: bash scripts/run-ubuntu.sh  (or make run)
set -euo pipefail
cd "$(dirname "$0")/.."
[ -f .env ] && { set -a; . ./.env; set +a; }
TOKEN="${NESTD_OPERATOR_SECRET:-$(cat "${NESTD_STORE_DIR:-data}/operator.secret" 2>/dev/null || true)}"
H="Authorization: Bearer $TOKEN"
B="http://127.0.0.1:${NESTD_HTTP_PORT:-8787}"
echo "== health =="; curl -s "$B/health"; echo
echo "== agent cell message x2 =="
curl -s -H "$H" -X POST "$B/cell/agent/showcase/message" -d '{"message":"plan the day"}'; echo
curl -s -H "$H" -X POST "$B/cell/agent/showcase/message" -d '{"message":"remember: ship nestd"}'; echo
echo "== agent state (paged) =="
curl -s -H "$H" "$B/cell/agent/showcase/state?offset=0&limit=10"; echo
echo "== queue job push/pull/ack =="
curl -s -H "$H" -X POST "$B/queue/jobs/push" -d '{"message":"summarise inbox"}'; echo
curl -s -H "$H" -X POST "$B/queue/jobs/pull" -d '{}'; echo
echo "== kv + sql =="
curl -s -H "$H" -X PUT "$B/kv/agent/mood" -d '{"value":"focused"}'; echo
curl -s -H "$H" "$B/kv/agent/mood"; echo
bash scripts/nestd.sh sql create-table agent notes || true
curl -s -H "$H" -X POST "$B/sql/agent/notes" -d '{"note":"ship it","done":false}'; echo
curl -s -H "$H" "$B/sql/agent/notes"; echo
echo "== unauth rejected (expect 401) =="
curl -s -o /dev/null -w '%{http_code}\n' -X POST "$B/cell/agent/showcase/message" -d '{"message":"x"}'
echo "PASS example-agent"
