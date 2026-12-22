#!/usr/bin/env bash
# Thin daemon client: same CLI args, via POST /operator/cli with
# curl+python3 only (no Erlang VM boot). Target <100 ms when the
# daemon is running. Falls back to ./bin/nestd when unreachable.
#   bash scripts/nestd-fast.sh kv get ns key
# Env: NESTD_HTTP_PORT (8787), NESTD_OPERATOR_SECRET (HMAC sign).
set -u
cd "$(dirname "$0")/.."
PORT="${NESTD_HTTP_PORT:-8787}"
[ $# -ge 1 ] || { ./bin/nestd help; exit 1; }
case "$1" in dev|help|--help) exec ./bin/nestd "$@" ;; esac

BODY="$(python3 -c 'import json,sys; print(json.dumps({"args":sys.argv[1:]}))' "$@")"
HDRS=(-H 'Content-Type: application/json')
if [ -n "${NESTD_OPERATOR_SECRET:-}" ]; then
  TS="$(date +%s)"; NONCE="cli-$$-$RANDOM"
  HASH="$(printf '%s' "$BODY" | sha256sum | cut -d' ' -f1)"
  SIG="$(printf 'POST\n/operator/cli\n%s\n%s\n%s' "$TS" "$NONCE" "$HASH" \
         | openssl dgst -sha256 -hmac "$NESTD_OPERATOR_SECRET" -r | cut -d' ' -f1)"
  HDRS+=(-H "x-nestd-ts: $TS" -H "x-nestd-nonce: $NONCE" -H "x-nestd-signature: $SIG")
fi
RESP="$(curl -sf -m 10 -X POST "http://127.0.0.1:$PORT/operator/cli" \
        "${HDRS[@]}" -d "$BODY" 2>/dev/null)" || exec ./bin/nestd "$@"
printf '%s' "$RESP" | python3 -c '
import json,sys
r=json.load(sys.stdin)
if r.get("ok"): print(r.get("output",""))
else: print("error:", r.get("error","")); sys.exit(1)'
