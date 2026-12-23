# Changelog

## 1.4.0 (2026-12-23) — external security review, all 14 flaws closed

External review found 14 flaws; all fixed and proven by full
`scripts/run-all.py` 7/7 on Ubuntu / OTP 27 after each patch
(security patch 1, async activation + supervision, incremental
persist).

### Security fixes (flaws 1-7, 14)

- Peer + peer-TLS frames: raw header, HMAC verified before any
  term decode, compressed ETF rejected. Wire format changed:
  both ends are nestd, upgrade together. Stored terms
  (cell state, bucket, fleet log) decode `[safe]` with size
  caps; corrupt data is an explicit error, never empty state.
- HTTP/TLS: header-stage pre-auth (Bearer/missing credential
  rejected before the body is read) + global in-flight body
  budget `max_inflight_body_bytes` (default 256MiB, excess
  503). HMAC now signs the full path+query and the node id as
  audience: external HMAC clients must sign path+query and
  include the target node id (from `/.well-known/nestd/health`),
  and operators must set a unique `node_id` per node (the
  default `node1` everywhere makes the audience identical).
- Operator secret file is created 0600 before secret bytes
  are written (same for store/backup tmp files).
- Cell claim TTL now follows `lease_ttl_ms` (was hardcoded
  10s, so a large configured TTL expired before first renew).

### Reliability fixes (flaws 8, 12, 13)
- Router fast path never resends after a possible delivery:
  only proven non-delivery (noproc / planned stop) retries
  (bounded), anything else is
  `{error, {outcome_unknown, _}}`. Fast-path access counts
  for LRU shed. Cell history is byte-capped
  (`cell_history_max_bytes`, default 1MiB; oversized messages
  count but store a truncated placeholder). Guest/SQLite
  output caps + total deadlines.

### Scale fixes (flaws 9, 9b, 10, 11)
- Resident-cell cap `max_resident_cells` (default 10000)
  sheds LRU cells before activating a new one.
- Async cell activation (patch 2a): first-touch claim, load,
  constructor and persist run in a per-key starter process,
  never in the router. Concurrent first-touch callers for one
  cell coalesce onto a single activation; other cells activate
  and send unblocked; the caller talks to the cell pid
  directly. Activation failure replies a typed error to all
  queued callers and a later retry can succeed. Shed during
  pending activation sheds after activation; delete during
  pending activation cancels queued senders with
  `{error, {cell_deleted, _}}` and the cell never resurrects.
- Supervisor wiring (patch 2a): resident cells run under a
  per-cell `nestd_cell_sup` supervisor (App/Class/Id aware,
  `cell_supervision` restart/strategy/intensity config,
  transient by default). Abnormal crash restarts from
  persisted state and the restarted pid becomes the routed
  pid; planned stops (idle, shed, self-fence) do not restart
  and leave no supervisor process behind. Permanent cells
  restart on any stop except explicit shed/delete. With the
  supervision feature off, cells start unsupervised. Resident
  + pending + restarting cells count toward
  `max_resident_cells` (LRU shed before activating beyond it;
  `nestd_pressure:enforce_cap/1` sheds on demand, latch and
  rebalance remain fleet-level pure decisions).
- Incremental cell persist (patch 2b, flaw 9b): the hot
  message path writes one small delta record plus an ack
  watermark instead of rewriting the full state twice
  (guarded + mirror). Snapshots are written at activation,
  shed/idle/terminate, alarm fire, and every
  `cell_delta_compact_after` messages (default 100; 0 =
  snapshot every message). Readers apply acked deltas in
  count order over the snapshot, verifying a hash chain;
  gap/hash/count mismatch is a typed corrupt error, never a
  silent fresh state. A stale owner's delta is fenced by
  owner checks and by the ack bound: an unacked record is
  never applied. Reply still waits for durability (delta +
  watermark). SQLite backend shares the same delta/fencing
  semantics; only the snapshot copy lives in SQLite.
  Measured: 50 x 1KB history, full state 100,559 B vs one
  delta record 1,156 B (~87x smaller per-message write).

### BREAKING changes

- Peer and peer-TLS wire format changed: upgrade both ends
  together; old and new peers cannot talk.
- External HMAC clients must sign the full path+query and
  include the target node id as audience (fetch it from
  `/.well-known/nestd/health`); operators must set a unique
  `node_id` per node.
- Oversized cell messages count but store a truncated
  placeholder in history (`cell_history_max_bytes`).
- A message whose delivery outcome cannot be proven returns
  `{error, {outcome_unknown, _}}` and is never resent by the
  router; callers must handle that reply.

## 1.3.1 (2026-12-22) — separate subsystem suite

- `scripts/test-separate.sh`: 20 subsystems, fresh process/store/
  ports each, scale/stress/restart/corrupt; SeaweedFS SKIP-not-PASS
  without endpoint. Wired into prod-check.
- Fixes found by it across cell/KV/queue/SQL/objects/workflow/
  cron/pubsub/RPC/WS/HTTP/deploy/backup/container/fleet/config/
  secrets/CLI/assets/multiapp/agent/workers/store/LTX/snap.
- README rewritten: clean-room celld-idea reimplementation,
  features, why Erlang, per-subsystem CLI/HTTP examples, prod
  deploy, honest limits.

## 1.3.0 (2026-12-22) — production-final

- Queue per-delivery ack/nack tokens (stale/foreign rejected,
  HTTP 400/409/404, CLI token arg, legacy typed error).
- RBAC data/operator/admin roles, TLS termination wired
  (fail-closed partial config), legacy secret AAD auto-migration
  + `migrate_legacy/0` sweep.
- Chaos/fuzz v12 (16 tests): kill-9, disk-full, corrupt,
  concurrent CAS/queue/SQL, HTTP/WS fuzz corpus, config/env
  matrix; strict JSON/env/store/KV/SQL/config/HTTP/WS parsers,
  stale CAS lock stealing, typed errors everywhere.
- Prod ops: compose prod profile, systemd install + env example,
  backup drill, upgrade compat, partition soak, SeaweedFS
  ETag HEAD-fallback + retry verify, `scripts/prod-check.sh`.
- Tests 227 + parity 87/87, test-cmds 62/62.

## 1.2.1 (2026-12-22) — deep-audit fix pass

- Auth: separate `NESTD_DATA_TOKEN` (Bearer/WS) vs operator
  secret (CLI signing); short/equal secrets fail boot; generic
  401; WS masking/fragment cap/segment validation.
- Containers hardened by default (network none, cap-drop ALL,
  no-new-privileges, pids, loopback ports); privileged opts need
  operator flag; fake backend needs `NESTD_ALLOW_FAKE=1`.
- Ownership wired: claim on activation, epoch-guarded persist,
  renew TTL/3, self-fence; acked-watermark reads (no stale
  resurrection); store fsync + atomic CAS-create + typed corrupt.
- SQL atomic base generation + CRC log + locked mutations + tx
  optimistic abort; queue file lock + unknown-ack errors;
  waker fleet hints fire-then-delete idempotent; KV tombstone
  LWW; deploy CAS generation + sha verify; backup excludes
  operator secret, restore empty-dir only; S3 missing-ETag
  ambiguous, 409 conflict, key encoding; gate epoch join +
  proof timeout + worker-DOWN notify; sqlite never re-executes
  ambiguous timeouts.
- Infra: compose bind/loopback + SeaweedFS healthcheck, CI
  compose/docker/verify jobs, publish guards, Dockerfile
  non-root, systemd unit, full Apache LICENSE, escript beam
  allowlist, parity honest labels, bench fail-on-violation.
- Tests: +22 v11 audit regressions (205 total), parity 87/87,
  test-cmds 62/62. Bench regenerated 2026-12-22 (fsync costs
  now included; warm p50 0.874 ms / p99 19.9 ms, not comparable
  to celld published numbers).

## 1.2.0 (2026-12-22) — engine only

- Fleet soak script, group-commit output gate, thin CLI default,
  SQL batch + sqlite pool, operator auth default-on, fuzz hardening.

## 1.1.0 (2026-12-22) — benchmark-driven optimisation

- CLI daemon-client mode: commands run inside the running daemon
  via `POST /operator/cli` (HMAC-signed when a secret is set),
  standalone fallback, `NESTD_DAEMON=0` forces standalone.
  `scripts/nestd-fast.sh` thin curl client for <100 ms cmds
  (Erlang VM boot alone is ~220-370 ms per escript invocation).
- SQL: ETS cache + append-log inserts + incremental indexes
  (~700 -> ~2,500 insert+select/s); sqlite3 persistent pooled
  port process with WAL (~45 ms -> ~1.3 ms per batch).
- WS: router ETS fast path (direct-to-cell), reply capped at
  last 50 messages, chunk-XOR unmask (~1,000 -> ~2,200 echo/s).
- Snapshot: parallel chunk compress/hash + unpack across
  schedulers (pack ~177 -> ~277-340 MB/s).
- CAS: exclusive-create claim (no lock), per-key lock with
  backoff+jitter, lock-free put (500 claimants ~2,300 ms ->
  ~75-130 ms, exactly 1 winner).
- publish.sh detached-HEAD guard; CI/release hardening
  (OTP 25 on ubuntu-22.04, sqlite3/zip, workspace zip path).
- Tests: +7 v8 (162 total), test-cmds 62, parity 87/87.

## 1.0.0 (2026-12-22)
Final closure. Audit vs celld 0.6.3 + upstream issues (ISSUES.md).
Added cell delete, cell gc --dry-run, deploy list/prune,
well-known health + node id, body limit 413, version command.
Removed leftover upstream branding in guest shim. Scope closed:
Ubuntu only, Docker only. RELEASE.md, FUTURE.md.
## 0.6.0
Docker only, Ubuntu only, SeaweedFS real bucket proof (MinIO image removed), OTP extras
feature-flagged, parity 87/87.
## 0.5.0
Rename to nestd (app name only), Parquet, state explorer,
multi-node + fault takeover proof.
## 0.1.0-0.4.0
Cell/fleet core, KV/queue/workflow/cron/SQL/objects, Docker
backend, parity audit 52.9% -> 89.7%.
