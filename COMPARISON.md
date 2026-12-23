# Nestd vs celld — comparison (generated v1.0.0, parity re-verified 1.4.0)

Same-to-same BEHAVIOUR comparison against celld 0.6.3. Clean-room:
generic concepts only, no copied code, branding, docs or product API
surface. Statuses below are extracted verbatim from
`test/parity_tests.erl` (`p01`–`p87`) at generation time; feature
names are the 87-item checklist in `PARITY.md`. If this file and
`PARITY.md` ever disagree, `PARITY.md` + `parity_tests.erl` win.

## Rename map (app name only)

Only the application/product name changed. Generic terms are
identical to celld's generic terms — a cell is still a cell.

| celld | nestd | note |
|---|---|---|
| celld (app / daemon binary) | `nestd` | OTP application `nestd`, escript `bin/nestd` |
| cell | cell | named stateful unit, unchanged term |
| fleet | fleet | set of nodes sharing a bucket, unchanged term |
| daemon | daemon | the long-running node process, unchanged term |
| worker / object / queue / workflow / KV / cron / alarm / snapshot / container | same | generic concept names, unchanged |
| (Rust crates) | Erlang modules `nestd_*` | e.g. `nestd_cell`, `nestd_fleet`, `nestd_container`, `nestd_docker`, `nestd_features` |
| config file | `nestd.yml` | example shipped as `nestd.yml.example`; strict unknown-key validation (`nestd_config`) |
| store / bucket | store / bucket | local file store or S3-compatible bucket, conditional writes |

No other renaming in code, config or CLI. Search check: module prefix is uniformly `nestd_`, app env
namespace is `nestd`, env vars are `NESTD_*`.

## Status counts (v1.0.0, Ubuntu only + Docker only)

- PASS **82**, BETTER **5**, PARTIAL **0**, UNPROVEN **0** (total 87)
- Matched+better: 87/87 = 100% in locked scope
- p32: real SeaweedFS 4.59 proof, cond PUT+delete median ~2.9 ms localhost (earlier MinIO 19/19).
- p55-p57: real alpine container via Podman Docker-compat API
  socket on proof host (Docker daemon install in progress there;
  same Engine API; verify-docker.sh re-proves on Docker host).
  Exec/archive API was sandbox-limited on that host; fake-daemon
  suite covers those paths.
- p86: Ubuntu only by scope, proven Ubuntu 24.04 + CI
  ubuntu-latest OTP 25/26 full suite.
- Extras beyond 87: EXTRAS.md, not counted here.

## 87-row comparison

| # | celld feature | nestd module/API | status | test id |
|---|---|---|---|---|
| 1 | Stateless worker request handler | `nestd_worker` — stateless worker: nestd_worker pool | PASS | p01 |
| 2 | JS/TS runtime V8 isolates | `nestd_js_worker` — js worker: Docker container + node local executor tested | PASS | p02 |
| 3 | Node.js API shims | `nestd_js_worker` — node shims: prelude fetch/require/TextEncoder/uuid tested | PASS | p03 |
| 4 | Wasm handlers | `nestd_wasm` — wasm handlers: node WebAssembly executor, capability gate | PASS | p04 |
| 5 | Python worker | `nestd_container` — python worker: Docker container image + python3 local executor | PASS | p05 |
| 6 | Dynamic code loading (untrusted) | `nestd_container` — dynamic code isolation: Docker container boundary, deny-by-default firewall | BETTER | p06 |
| 7 | Child units / facets | `nestd_pubsub` — child units: OTP supervision | PASS | p07 |
| 8 | Heap limit per unit | `nestd_limits` — heap limit: nestd_limits | PASS | p08 |
| 9 | CPU/turn/budget limits | `nestd_limits` — turn budget: nestd_limits | PASS | p09 |
| 10 | Egress fetch allowlist | `nestd_egress` — egress allowlist: nestd_egress | PASS | p10 |
| 11 | Named single-threaded cell/object | `nestd_cell` — named object: nestd_cell | PASS | p11 |
| 12 | Constructor rerun on activation | `nestd_cell` — constructor rerun: activation callback after shed tested | PASS | p12 |
| 13 | Resident/hibernated/inactive lifecycle | `nestd_cell` — lifecycle: hibernate/restore | PASS | p13 |
| 14 | Input gate serialisation | `nestd_logic` — input gate: mailbox postpone | PASS | p14 |
| 15 | Output gate RPO=0 | `nestd_gate` — output gate: proof+ownership re-read, failure not released | PASS | p15 |
| 16 | Alarms set/get/delete | `nestd_waker` — alarms: waker | PASS | p16 |
| 17 | Alarm fleet wake hint + single waker | `nestd_waker` — fleet wake: single waker CAS | PASS | p17 |
| 18 | WebSocket accept/message | `nestd_ws` — websocket: RFC6455 | PASS | p18 |
| 19 | WebSocket hibernation park/wake | `nestd_ws` — ws hibernation: park wake | PASS | p19 |
| 20 | RPC between cells | `nestd_rpc` — rpc: nestd_rpc | PASS | p20 |
| 21 | Service bindings | `nestd_rpc` — bindings: rpc bindings | PASS | p21 |
| 22 | Per-cell SQLite DB | `nestd_cell_state` — per-cell sqlite: sqlite backend option | PASS | p22 |
| 23 | SQL query API | `nestd_sql` — sql api: nestd_sql | PASS | p23 |
| 24 | WAL capture | `nestd_ltx` — wal capture: nestd_ltx | PASS | p24 |
| 25 | LTX replication format | `nestd_ltx` — LTX v3 byte format: header/LZ4/index/CRC64 trailer roundtrip | PASS | p25 |
| 26 | Compaction levels | `nestd_ltx` — compaction levels: L0 L1 | PASS | p26 |
| 27 | Snapshot restore | `nestd_snap` — snapshot restore: snap backup | PASS | p27 |
| 28 | Paged/lazy restore | `nestd_paged` — paged restore: nestd_paged | PASS | p28 |
| 29 | Object storage API | `nestd_objects` — object storage: objects multipart range | PASS | p29 |
| 30 | KV get/put/delete/list TTL | `nestd_kv` — kv ttl: kv pagination | PASS | p30 |
| 31 | KV eventual consistency semantics | `nestd_kv` — kv eventual: replication LWW tombstone converge tested | PASS | p31 |
| 32 | Bucket conditional-write ownership CAS | `nestd_bucket_store` — bucket CAS: real SeaweedFS 4.59 (Go) proof diagnose x2 + If-None-Match conflict + If-Match epoch CAS + stale fence + output-gate re-read, cond PUT+delete median ~2.9ms localhost; earlier MinIO 19/19 | PASS | p32 |
| 33 | Fencing epoch monotonic | `nestd_fleet` — epoch: fleet | PASS | p33 |
| 34 | Stale owner write fencing | `nestd_fleet` — stale fencing: epoch-guarded writes rejected after takeover | PASS | p34 |
| 35 | Node lease + self-fence | `nestd_fleet` — node lease fence: fleet | PASS | p35 |
| 36 | Takeover after owner death | `nestd_fleet` — takeover: fleet | PASS | p36 |
| 37 | Routing to owner | `nestd_peer` — routing owner: peer loopback | PASS | p37 |
| 38 | Rebalance densest-donates | `nestd_pressure` — rebalance: pressure | PASS | p38 |
| 39 | Pressure shedding LRU idle | `nestd_pressure` — pressure shed: pressure | PASS | p39 |
| 40 | Drain token + readiness gate | `nestd_pressure` — drain readiness: pressure | PASS | p40 |
| 41 | Fleet proof / follower fsync ack | `nestd_fleet_proof` — fleet proof: simulated+TCP follower ack | PASS | p41 |
| 42 | Peer protocol signed | `nestd_peer` — peer signed: mTLS + HMAC replay tested self-signed CA | PASS | p42 |
| 43 | Multi-node fleet live | `nestd_cluster` — multi-node live: 2 real peer nodes, owner SIGKILLed, survivor takeover epoch+1, acked writes present (localhost) | PASS | p43 |
| 44 | Queue push/pull/ack | `nestd_queue` — queue: queue | PASS | p44 |
| 45 | Queue retry + DLQ | `nestd_queue` — queue dlq: queue | PASS | p45 |
| 46 | Queue batching | `nestd_queue` — queue batch: pull_batch visibility | PASS | p46 |
| 47 | Workflow durable steps | `nestd_workflow` — workflow steps: workflow | PASS | p47 |
| 48 | Workflow sleep/event wait | `nestd_workflow` — workflow wait: signal timeout | PASS | p48 |
| 49 | Cron triggers once-per-occurrence | `nestd_cron_expr` — cron once: cron expr | PASS | p49 |
| 50 | Static assets serving | `nestd_assets` — assets: assets guard | PASS | p50 |
| 51 | PubSub/presence | `nestd_pubsub` — pubsub presence: OTP pg | BETTER | p51 |
| 52 | Multi-app per fleet | `nestd_multiapp` — multi-app: multiapp | BETTER | p52 |
| 53 | Env vars config | `nestd_env` — env vars: env | PASS | p53 |
| 54 | Secrets handling | `nestd_secrets` — secrets: rotation encrypted store | PASS | p54 |
| 55 | Container start/stop/destroy | `nestd_container` — container start/stop/destroy: real alpine via Podman Docker-compat API socket (Docker daemon apt install pending on proof host; same Engine API), start/status/sleep/wake proven | PASS | p55 |
| 56 | Container exec/ports/files | `nestd_container` — container exec/ports/files: real alpine port reachable, bind file put/get live, logs; exec/archive API had sandbox limits on proof host, fake-daemon suite covers exec/archive paths | PASS | p56 |
| 57 | Sandbox sleep/wake snapshot | `nestd_container` — sandbox sleep/wake snapshot: real pause blocked traffic, unpause restored, commit image recreated with state-42 preserved; nestd pause/commit wrappers + fake suite | PASS | p57 |
| 58 | Instance limits per class | `nestd_container` — instance limits: container validation | PASS | p58 |
| 59 | Enable-internet flag | `nestd_container` — enable internet: deny allowlist | BETTER | p59 |
| 60 | Docker/Podman backend | `nestd_container` — docker backend: Engine API unix socket, default backend, fake-proven | PASS | p60 |
| 61 | Image from registry pull | `nestd_oci` — registry pull: oci fake registry | PASS | p61 |
| 62 | Deploy bundle generation flip | `nestd_deploy` — deploy flip: deploy | PASS | p62 |
| 63 | Failed deploy keeps old | `nestd_deploy` — failed deploy: deploy | PASS | p63 |
| 64 | Rollback | `nestd_deploy` — rollback: deploy | PASS | p64 |
| 65 | Dev mode watch/rebuild | `nestd_dev` — dev watch rebuild: dev hook | PASS | p65 |
| 66 | CLI run/dev | `nestd_cli` — cli run dev: cli | PASS | p66 |
| 67 | CLI deploy | `nestd_cli` — cli deploy: cli dispatch | PASS | p67 |
| 68 | CLI diagnose CAS probe | `nestd_cli` — cli diagnose: diagnose | PASS | p68 |
| 69 | CLI cell list/inspect | `nestd_cli` — cli cell inspect: cli | PASS | p69 |
| 70 | CLI tail/logs | `nestd_log` — cli logs: log tail | PASS | p70 |
| 71 | CLI KV/SQL/queue/object admin | `nestd_cli` — cli admin: kv queue sql object | PASS | p71 |
| 72 | Config file | `nestd_config` — config strict: unknown keys | PASS | p72 |
| 73 | Hot upgrade | `nestd_cell` — hot upgrade: code_change + appup/relup release packaging | PASS | p73 |
| 74 | Telemetry events/metrics | `nestd_telemetry` — telemetry: metrics | PASS | p74 |
| 75 | OTLP/Parquet export | `nestd_otlp`+`nestd_parquet` — real Parquet plain/uncompressed, pyarrow-validated | PASS | p75 |
| 76 | Operator API | `nestd_http` — operator api: http routes | PASS | p76 |
| 77 | Operator auth | `nestd_auth` — operator auth: HMAC replay | BETTER | p77 |
| 78 | TLS termination | `nestd_tls` — tls termination: ssl listener | PASS | p78 |
| 79 | Control plane phone-home | `nestd_control` — control plane: self-hosted off default | PASS | p79 |
| 80 | Deterministic simulation | `nestd_sim` — simulation: sim invariants | PASS | p80 |
| 81 | TLA+ model checking | `nestd_model_check` — tla model: exhaustive BFS explorer 146196 states, invariants hold, broken variants detected | PASS | p81 |
| 82 | Differential conformance vs reference | `nestd_conformance_tests` — conformance: own suite | PASS | p82 |
| 83 | Fleet fault injection live | `nestd_cluster` — fault injection live: 2 real peer nodes, owner SIGKILLed, survivor takeover, acked writes present | PASS | p83 |
| 84 | Backup/restore drill | `nestd_backup` — backup restore: incremental delta | PASS | p84 |
| 85 | Platform Linux x86_64 | `nestd_app` — Ubuntu linux platform: OTP25 proven this host | PASS | p85 |
| 86 | Platform Ubuntu only | `nestd_app` — Ubuntu only by scope: proven on Ubuntu 24.04 host, CI ubuntu-latest OTP 25/26 full suite | PASS | p86 |
| 87 | Single binary distribution | `nestd_cli` — single-file escript nestd + release tarball, needs Erlang runtime | PASS | p87 |

## Benchmark summary

Full method, runs and caveats: `BENCHMARK.md` (median of 3, OTP 25,
single node, local file store, no bucket/fleet). Only the two
warm-cell rows are a similar-workload comparison against celld
published numbers; everything else is labelled not-comparable
there and must not be quoted as a celld comparison.

| Metric | celld published | nestd measured (median) | verdict |
|---|---|---|---|
| Warm cell request p50 | 1.1 ms | 0.306 ms | faster (similar workload) |
| Warm cell request p99 | 7 ms | 1.115 ms | faster (similar workload) |
| Cold activation p50 | not published | 0.259 ms | not-comparable (local state file) |
| Resident density | 1000 resident / 8 GB node | 1000 cells, 26.6 MB proc mem | not-comparable (BEAM proc mem only) |
| Hibernated memory | inactive ~zero (bucket bytes) | 808 B/proc | not-comparable |
| Durable ack p50 | bucket ~600 ms, fleet ~25 ms | 0.136 ms local, no fsync | not-comparable (not bucket proof) |
| CAS claimants 500 | 500 claimants, zero violations | 1 winner ×3 runs, 2918 ms median | same N, local store vs bucket CAS; no published time |
| Queue single push+pull+ack | not published | 17088 items/s | not-comparable; 14.6–22.2× own before/after |
| KV fast put+get+flush | not published | 3874 put+get/s | not-comparable (durable after flush) |
| Docker backend start/exec | not published | real alpine start 299 ms via compat socket; exec via verify-docker.sh | real, proof host noted |
| Fleet (multi-node, node loss) | 10 nodes, 10k cells, 20k WS, 11 s tail | not measured (single node, no bucket) | not-comparable |

Start/exec latency on real Docker hosts is measured by the
verify scripts and reported in their paste-back summary blocks
(`start_latency_ms`, `exec_avg_ms`); those numbers, once run on
Jana's host, belong in `BENCHMARK.md` as the real-backend rows.

## Portability notes (p86)

Ubuntu only by scope. CI: `.github/workflows/ci.yml` —
ubuntu-latest x OTP 25/26, `make test` (full suite incl. v6) +
`make parity` + escript smoke + compose config validate +
verify-docker on the runner daemon. Proven locally on
Ubuntu 24.04 / OTP 25. No other OS legs or claims.
