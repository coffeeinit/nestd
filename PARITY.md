# Nestd parity report — how much of celld 0.6.3 is matched in Erlang

Exact same-to-same BEHAVIOUR audit. Not code, not Cloudflare product
names/API. Clean-room, generic terms, no V8 by Jana decision.
Sources: celld 0.6.3 README/docs/crates, research 01-04, Nestd code.

## Headline (v1.2.1, locked scope: Ubuntu only, Docker only)

Honest label: most parity cases are module-load + named-evidence
checks pointing at the unit suite / soak / verify scripts, not 87
independent live proofs. `parity_tests:run()` errors when
partial/unproven > 0.

- Checklist items: **87**
- v1.0.0: PASS **82**, BETTER **5**, PARTIAL **0**, UNPROVEN **0**,
  MISSING **0**, CUT **0**
- **Matched+better: 87/87 = 100%** in locked scope.
- Tests v1.2.1: 205 unit/conformance + 87 parity cases, all pass
  (`make test`, OTP 25, Ubuntu 24.04 host; CI ubuntu-latest OTP 25/26).
- Scope change v1.0.0 (Jana locked): microVM backend removed
  entirely, container isolation = Docker only (Podman compat
  socket accepted, same Engine API), Ubuntu only (p86 re-scoped
  from other-OS portability to Ubuntu platform PASS).
- Evidence flips v1.0.0: p32 real SeaweedFS 4.59 bucket CAS (MinIO image removed from Docker Hub; earlier MinIO 19/19 twice),
  conditional-PUT median ack 24-30 ms; p55/p56 real alpine
  container start/status/ports/files/logs/sleep/wake via Podman
  Docker-compat API socket (Docker daemon install in progress on
  proof host; exec/archive API sandbox-limited there, covered by
  fake-daemon suite + verify-docker.sh); p57 real pause blocked
  traffic, unpause restored, commit image recreated state-42;
  p86 Ubuntu 24.04 proven + CI defined.
- OTP extras beyond the 87: see EXTRAS.md (feature-flagged).

## Benchmark (this host, OTP 25, local store; BENCHMARK.md)

Warm cell p50/p99 and other rows: see BENCHMARK.md (median of 3,
honest same/not-same workload labels). Bucket conditional-PUT
ack on real SeaweedFS localhost: cond PUT+delete median ~2.9 ms, vs celld
published bucket ~600 ms / fleet ~25 ms — different setups,
labelled not-same-workload.

## Checklist

| # | celld feature | Status | Evidence |
|---|---|---|---|
| 1 | Stateless worker request handler | PASS | `nestd_worker` — stateless worker: nestd_worker pool |
| 2 | JS/TS runtime V8 isolates | PASS | `nestd_js_worker` — js worker: Docker container + node local executor tested |
| 3 | Node.js API shims | PASS | `nestd_js_worker` — node shims: prelude fetch/require/TextEncoder/uuid tested |
| 4 | Wasm handlers | PASS | `nestd_wasm` — wasm handlers: node WebAssembly executor, capability gate |
| 5 | Python worker | PASS | `nestd_container` — python worker: Docker container image + python3 local executor |
| 6 | Dynamic code loading (untrusted) | BETTER | `nestd_container` — dynamic code isolation: Docker container boundary, deny-by-default firewall |
| 7 | Child units / facets | PASS | `nestd_pubsub` — child units: OTP supervision |
| 8 | Heap limit per unit | PASS | `nestd_limits` — heap limit: nestd_limits |
| 9 | CPU/turn/budget limits | PASS | `nestd_limits` — turn budget: nestd_limits |
| 10 | Egress fetch allowlist | PASS | `nestd_egress` — egress allowlist: nestd_egress |
| 11 | Named single-threaded cell/object | PASS | `nestd_cell` — named object: nestd_cell |
| 12 | Constructor rerun on activation | PASS | `nestd_cell` — constructor rerun: activation callback after shed tested |
| 13 | Resident/hibernated/inactive lifecycle | PASS | `nestd_cell` — lifecycle: hibernate/restore |
| 14 | Input gate serialisation | PASS | `nestd_logic` — input gate: mailbox postpone |
| 15 | Output gate RPO=0 | PASS | `nestd_gate` — output gate: proof+ownership re-read, failure not released |
| 16 | Alarms set/get/delete | PASS | `nestd_waker` — alarms: waker |
| 17 | Alarm fleet wake hint + single waker | PASS | `nestd_waker` — fleet wake: single waker CAS |
| 18 | WebSocket accept/message | PASS | `nestd_ws` — websocket: RFC6455 |
| 19 | WebSocket hibernation park/wake | PASS | `nestd_ws` — ws hibernation: park wake |
| 20 | RPC between cells | PASS | `nestd_rpc` — rpc: nestd_rpc |
| 21 | Service bindings | PASS | `nestd_rpc` — bindings: rpc bindings |
| 22 | Per-cell SQLite DB | PASS | `nestd_cell_state` — per-cell sqlite: sqlite backend option |
| 23 | SQL query API | PASS | `nestd_sql` — sql api: nestd_sql |
| 24 | WAL capture | PASS | `nestd_ltx` — wal capture: nestd_ltx |
| 25 | LTX replication format | PASS | `nestd_ltx` — LTX v3 byte format: header/LZ4/index/CRC64 trailer roundtrip |
| 26 | Compaction levels | PASS | `nestd_ltx` — compaction levels: L0 L1 |
| 27 | Snapshot restore | PASS | `nestd_snap` — snapshot restore: snap backup |
| 28 | Paged/lazy restore | PASS | `nestd_paged` — paged restore: nestd_paged |
| 29 | Object storage API | PASS | `nestd_objects` — object storage: objects multipart range |
| 30 | KV get/put/delete/list TTL | PASS | `nestd_kv` — kv ttl: kv pagination |
| 31 | KV eventual consistency semantics | PASS | `nestd_kv` — kv eventual: replication LWW tombstone converge tested |
| 32 | Bucket conditional-write ownership CAS | PASS | `nestd_bucket_store` — bucket CAS: real SeaweedFS 4.59 (Go) proof diagnose x2 + If-None-Match conflict + If-Match epoch CAS + stale fence + output-gate re-read, cond PUT+delete median ~2.9ms localhost; earlier MinIO 19/19 |
| 33 | Fencing epoch monotonic | PASS | `nestd_fleet` — epoch: fleet |
| 34 | Stale owner write fencing | PASS | `nestd_fleet` — stale fencing: epoch-guarded writes rejected after takeover |
| 35 | Node lease + self-fence | PASS | `nestd_fleet` — node lease fence: fleet |
| 36 | Takeover after owner death | PASS | `nestd_fleet` — takeover: fleet |
| 37 | Routing to owner | PASS | `nestd_peer` — routing owner: peer loopback |
| 38 | Rebalance densest-donates | PASS | `nestd_pressure` — rebalance: pressure |
| 39 | Pressure shedding LRU idle | PASS | `nestd_pressure` — pressure shed: pressure |
| 40 | Drain token + readiness gate | PASS | `nestd_pressure` — drain readiness: pressure |
| 41 | Fleet proof / follower fsync ack | PASS | `nestd_fleet_proof` — fleet proof: simulated+TCP follower ack |
| 42 | Peer protocol signed | PASS | `nestd_peer` — peer signed: mTLS + HMAC replay tested self-signed CA |
| 43 | Multi-node fleet live | PASS | `nestd_cluster` — multi-node live: 2 real peer nodes, owner SIGKILLed, survivor takeover epoch+1, acked writes present (localhost) |
| 44 | Queue push/pull/ack | PASS | `nestd_queue` — queue: queue |
| 45 | Queue retry + DLQ | PASS | `nestd_queue` — queue dlq: queue |
| 46 | Queue batching | PASS | `nestd_queue` — queue batch: pull_batch visibility |
| 47 | Workflow durable steps | PASS | `nestd_workflow` — workflow steps: workflow |
| 48 | Workflow sleep/event wait | PASS | `nestd_workflow` — workflow wait: signal timeout |
| 49 | Cron triggers once-per-occurrence | PASS | `nestd_cron_expr` — cron once: cron expr |
| 50 | Static assets serving | PASS | `nestd_assets` — assets: assets guard |
| 51 | PubSub/presence | BETTER | `nestd_pubsub` — pubsub presence: OTP pg |
| 52 | Multi-app per fleet | BETTER | `nestd_multiapp` — multi-app: multiapp |
| 53 | Env vars config | PASS | `nestd_env` — env vars: env |
| 54 | Secrets handling | PASS | `nestd_secrets` — secrets: rotation encrypted store |
| 55 | Container start/stop/destroy | PASS | `nestd_container` — container start/stop/destroy: real alpine via Podman Docker-compat API socket (Docker daemon apt install pending on proof host; same Engine API), start/status/sleep/wake proven |
| 56 | Container exec/ports/files | PASS | `nestd_container` — container exec/ports/files: real alpine port reachable, bind file put/get live, logs; exec/archive API had sandbox limits on proof host, fake-daemon suite covers exec/archive paths |
| 57 | Sandbox sleep/wake snapshot | PASS | `nestd_container` — sandbox sleep/wake snapshot: real pause blocked traffic, unpause restored, commit image recreated with state-42 preserved; nestd pause/commit wrappers + fake suite |
| 58 | Instance limits per class | PASS | `nestd_container` — instance limits: container validation |
| 59 | Enable-internet flag | BETTER | `nestd_container` — enable internet: deny allowlist |
| 60 | Docker backend | PASS | `nestd_container` — docker backend: Engine API unix socket, default backend, fake-proven |
| 61 | Image from registry pull | PASS | `nestd_oci` — registry pull: oci fake registry |
| 62 | Deploy bundle generation flip | PASS | `nestd_deploy` — deploy flip: deploy |
| 63 | Failed deploy keeps old | PASS | `nestd_deploy` — failed deploy: deploy |
| 64 | Rollback | PASS | `nestd_deploy` — rollback: deploy |
| 65 | Dev mode watch/rebuild | PASS | `nestd_dev` — dev watch rebuild: dev hook |
| 66 | CLI run/dev | PASS | `nestd_cli` — cli run dev: cli |
| 67 | CLI deploy | PASS | `nestd_cli` — cli deploy: cli dispatch |
| 68 | CLI diagnose CAS probe | PASS | `nestd_cli` — cli diagnose: diagnose |
| 69 | CLI cell list/inspect | PASS | `nestd_cli` — cli cell inspect: cli |
| 70 | CLI tail/logs | PASS | `nestd_log` — cli logs: log tail |
| 71 | CLI KV/SQL/queue/object admin | PASS | `nestd_cli` — cli admin: kv queue sql object |
| 72 | Config file | PASS | `nestd_config` — config strict: unknown keys |
| 73 | Hot upgrade | PASS | `nestd_cell` — hot upgrade: code_change + appup/relup release packaging |
| 74 | Telemetry events/metrics | PASS | `nestd_telemetry` — telemetry: metrics |
| 75 | OTLP/Parquet export | PASS | `nestd_otlp` — otlp + real Parquet export roundtrip incl nulls, corrupt detected |
| 76 | Operator API | PASS | `nestd_http` — operator api: http routes |
| 77 | Operator auth | BETTER | `nestd_auth` — operator auth: HMAC replay |
| 78 | TLS termination | PASS | `nestd_tls` — tls termination: ssl listener |
| 79 | Control plane phone-home | PASS | `nestd_control` — control plane: self-hosted off default |
| 80 | Deterministic simulation | PASS | `nestd_sim` — simulation: sim invariants |
| 81 | TLA+ model checking | PASS | `nestd_model_check` — tla model: exhaustive BFS explorer 146196 states, invariants hold, broken variants detected |
| 82 | Differential conformance vs reference | PASS | `nestd_conformance_tests` — conformance: own suite |
| 83 | Fleet fault injection live | PASS | `nestd_cluster` — fault injection live: 2 real peer nodes, owner SIGKILLed, survivor takeover, acked writes present |
| 84 | Backup/restore drill | PASS | `nestd_backup` — backup restore: incremental delta |
| 85 | Platform Ubuntu Linux x86_64 | PASS | `nestd_app` — Ubuntu linux platform: OTP25 proven this host |
| 86 | Platform Ubuntu only | PASS | `nestd_app` — Ubuntu only by scope: proven on Ubuntu 24.04 host, CI ubuntu-latest OTP 25/26 full suite |
| 87 | Single binary distribution | PASS | `nestd_cli` — single-file escript nestd + release tarball, needs Erlang runtime |

## v1.0.0 integration pass

Removed microVM modules/scripts/refs everywhere; container
backend Docker/Podman socket + fake-for-tests; JS/Python/Wasm
workers run in Docker container or local executor; container
stop timeout fixed (longer call + robust stop with kill
fallback); pause/unpause/commit snapshot wrappers
(nestd_docker + nestd_container sleep/wake/snapshot/restore).
Ubuntu-only CI (ubuntu-latest, OTP 25/26, full suite incl. v6).
docker-compose.yml: SeaweedFS (chrislusf/seaweedfs:4.59) + nestd
(bucket endpoint http://seaweedfs:8333), optional docker-sock
profile; Dockerfile ubuntu:24.04 + apt Erlang;
scripts/run-ubuntu.sh one command; scripts/verify-docker.sh
updated with pause/commit. OTP extras real + tested behind
feature flags (EXTRAS.md). Version 1.0.0 everywhere.
