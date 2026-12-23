# nestd 1.4.0 — external security review, all 14 flaws closed

Locked scope: Ubuntu only, Docker only (Engine API socket,
Podman compat socket same API), app name nestd, cell/fleet/daemon
terms unchanged. No microVM backend, no other OS, no JS engine
in daemon, no phone-home control plane. JS/Python/Wasm worker
code runs in Docker guest images or the local executor, not in a
native V8 in the daemon.

Parity: 87/87 vs celld 0.6.3 behaviour checklist (82 PASS,
5 BETTER, 0 partial, 0 missing in locked scope; PARITY.md,
COMPARISON.md). Warm cell p50 0.632 ms measured on the
maintainer's Ubuntu machine (OTP 27) vs celld's published
1.1 ms; not same-host side-by-side, see BENCHMARK.md.

1.4.0 closes all 14 flaws from an external code review:
decode-before-signature memory exhaustion, unsafe stored-term
decode, body-before-auth memory use, unsigned query string,
cross-node replay, secret-file permission race, duplicate
message delivery, unbounded cell history bytes, serial cell
activation, unwired supervisor/resident cap, stale LRU time,
unbounded command output, and hardcoded claim TTL. Hot-path
persist is now incremental delta records (~87x smaller
per-message write measured at 50 x 1KB history). Full detail:
CHANGELOG.md 1.4.0.

BREAKING: peer/peer-TLS wire format (upgrade both ends
together); external HMAC clients sign full path+query and the
target node id as audience, unique `node_id` per node;
oversized cell messages store a truncated history placeholder;
unprovable delivery returns `{error, {outcome_unknown, _}}`
and is never resent.

Honest limits: Ubuntu + Docker scope only; bucket live path
and multi-host partition soak are less proven than the local
store path (SeaweedFS CAS proven, fleet soak single-host);
no Cloudflare Workers/Wrangler compatibility, engine only,
no UI.

Release gate: `python3 scripts/run-all.py` 7/7 (bench,
make-test, parity, prod-check, readme-examples, separate,
test-cmds) on Ubuntu / OTP 27. `scripts/publish.sh` refuses
to publish unless run-all is green and tag matches `vsn` in
src/nestd.app.src. Real Docker host proof:
scripts/verify-docker.sh. Real bucket:
scripts/verify-bucket.sh.
