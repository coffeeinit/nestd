# Nestd

[![CI](https://github.com/coffeeinit/nestd/actions/workflows/ci.yml/badge.svg)](https://github.com/coffeeinit/nestd/actions/workflows/ci.yml)
[![Release](https://img.shields.io/github/v/release/coffeeinit/nestd)](https://github.com/coffeeinit/nestd/releases)
[![License](https://img.shields.io/badge/license-Apache--2.0-blue.svg)](LICENSE)
[![Erlang/OTP](https://img.shields.io/badge/Erlang%2FOTP-25%2B-red.svg)](https://www.erlang.org)
[![Ubuntu](https://img.shields.io/badge/Ubuntu-only-orange.svg)](#ubuntu-install)

**Named stateful cells, Erlang/OTP engine only — no UI.**
One cell = one actor (`gen_statem`) with persisted state, inbox,
alarm, hibernation. Fleet ownership by bucket CAS + epoch fencing,
output gate releases replies only after durability proof.
**Ubuntu only. Docker only** for worker/container isolation.
No JS engine in the daemon, zero external Erlang dependencies:
pure OTP stdlib, builds with `erlc` (rebar3 optional).

Version **1.3.0 production-final** · tests **227 + 87 parity (87/87)** ·
test-cmds **62/62** · fleet soak **3 nodes / 10,000 cells /
2,000 WS / owner-kill takeover** (SOAK.md)

Clean-room design: generic concepts only (worker, object, queue,
workflow, KV, cron, alarm, snapshot, container). Own names,
formats, packages. No copied code or product API surface.

## Nestd vs celld

| | celld 0.6.3 (archived) | nestd 1.3.0 |
|---|---|---|
| Language / runtime | Rust + V8 isolates | Erlang/OTP actors, no V8 in daemon |
| Unit | Durable Object (named, SQLite, alarm, WS hibernation) | cell (named `gen_statem`, SQLite/file state, alarm, hibernation ~792 B) |
| Worker code | JS/Wasm/Python in daemon/guest | JS/Python/Wasm in Docker guest images |
| Ownership | bucket conditional write + epoch fencing | same concept: SeaweedFS S3 CAS + epoch, stale writers fenced |
| Durability | output gate, bucket/fleet proof | output gate + group commit (100 replies / 1 proof), bucket proof |
| Fleet | nodes sharing one bucket, no control plane | same shape, 3-node soak proven, no phone-home |
| Services | KV, Queues, D1, R2, Workflows, Cron, assets | KV, queue, SQL/SQLite, objects, workflow, cron, assets, pubsub, RPC |
| Warm request | p50 1.1 ms / p99 7 ms (published) | p50 0.874 ms / p99 19.9 ms (local fsync store, 2026-12-22; not comparable) |
| Density | ~1,000 resident / 8 GB node (sizing) | 1,000 resident ≈ 51 MB proc mem; 10,000 cells in soak |
| Auth | operator API mostly unauthenticated (beta) | operator + data API auth ON by default, fail closed |
| Scope | Linux/macOS, Cloudflare API compat | Ubuntu only, Docker only, own API, engine only (no UI) |

Parity checklist: 87/87 in locked scope (PARITY.md, COMPARISON.md).
Benchmarks are local/similar-workload, not same-host side-by-side;
see BENCHMARK.md for honest labels.

## Security defaults (1.3.0 production-final)

- Operator API **and** data API (cell/queue/pubsub/RPC/SQL/KV/
  fleet/deploy/metrics/WS) require auth by default. Health/assets open.
- **Separate credentials (A1):** `NESTD_OPERATOR_SECRET` signs
  operator CLI requests only; `NESTD_DATA_TOKEN` is the Bearer/WS
  data credential. They must differ and be >= 16 chars or boot
  fails closed. Fallback: with no data token set the operator
  secret still works on data routes, but operator CLI
  backup/restore/deploy path args are then restricted to the
  store dir. Compose/run-ubuntu always set both, distinct.
- Secret: `NESTD_OPERATOR_SECRET` env, else generated
  `<store_dir>/operator.secret` (0600) at first boot.
- Containers default `network_mode none`, cap-drop ALL,
  no-new-privileges, pids limit, ports on 127.0.0.1; binds/
  cap_add/host networking/docker socket need operator flag.
  Fake backend refused unless `NESTD_ALLOW_FAKE=1` (tests only).
- Store puts fsync tmp+dir (0600 files, 0700 dir); cell
  activation claims bucket/local ownership (epoch), persists
  guarded, renews at TTL/3 and self-fences on loss.
- Compose: secrets **required** (no defaults, fail closed;
  `run-ubuntu.sh` generates `.env` 0600), all ports bind
  `127.0.0.1` only (nestd, WS, SeaweedFS, docker-sock profile).
- Container egress deny-by-default allowlist; private/metadata
  ranges always denied. Opt-outs are explicit:
  `NESTD_OPERATOR_AUTH=off`, `NESTD_DATA_AUTH=off` (local dev only).


## Why we built this

celld showed a good shape: many named stateful units, cheap when
idle, one owner at a time, durability proven before replying.
Then it was archived. We wanted that shape as **our own engine**,
without Cloudflare API compatibility, without a JS engine in the
daemon, and without a control plane phoning home — clean-room,
own names and formats, Ubuntu + Docker only, engine only (no UI).

Erlang/OTP is the advantage: a cell is literally an actor.
Mailbox serialisation removes in-cell races, supervision restarts
one crashed cell without touching neighbours, hibernation makes
idle cells ~792 bytes, and hot upgrade / pg / backpressure come
from OTP instead of being rebuilt. Worker code (JS/Python/Wasm)
runs isolated in Docker guest images with deny-by-default egress;
the daemon never executes untrusted code in-process.

## Architecture

```text
  CLI (thin client)   HTTP API          WebSocket
        \                |                   /
         \               v                  v
          +------->  nestd daemon (Erlang/OTP)  <-------+
          |          router (ETS fast path)            |
          |             |                              |
          |     +-------+--------+-------+             |
          |     v       v        v       v             |
          |   cell    cell     cell    cell   gen_statem actors
          |  (state) (alarm)  (inbox) (hibernated)     |
          |     |                                      |
          |  output gate -- group commit -- proof      |
          |     |                                      |
          +-- fleet: lease + epoch fencing             |
                      |                                |
              bucket CAS (SeaweedFS S3) ---------------+
              own.json / epoch state / snapshots

  worker code -> Docker container (deny egress allowlist)
  services: KV - queue - SQL/SQLite - objects - workflow -
            cron - pubsub - RPC - assets - deploy/rollback
```

Request flow: route to cell owner → cell wakes → mailbox
serialises → state read/write → bucket CAS ownership + epoch
check → output gate holds reply until durability proof →
idle cell hibernates → alarm/queue/cron/WS wakes it.

## Benchmarks (local, honest labels in BENCHMARK.md)

| Metric | nestd 1.3.0 (2026-12-22, this host) | celld published |
|---|---:|---:|
| Warm cell p50 / p99 | 0.874 / 19.9 ms (fsync persist) | 1.1 / 7 ms |
| Resident 1,000 cells | 36.2 MB proc mem | ~1,000 / 8 GB node (sizing) |
| Hibernated cell | 808 B | inactive ~zero (bucket bytes) |
| Queue batch | 740,302 items/s | not published |
| SQL insert_batch | 404,531 rows/s (batch+cache) | not published |
| Output gate group commit | 100 replies / 1 proof, 8.9 ms | bucket ack ~600 ms, fleet ~25 ms |
| Fleet soak | 3 nodes, 10k cells, 2k WS, takeover 29 ms | 10 nodes, 10k cells, 20k WS, 11 s tail (2-node loss) |
| CLI thin client | ~123 ms median here | — |

Not same-host side-by-side; celld numbers are its published
lab figures, nestd numbers are this host. See BENCHMARK.md,
BENCHMARK-CMDS.md, SOAK.md.

## Quickstart

```sh
bash scripts/run-ubuntu.sh     # SeaweedFS + nestd, secrets in .env
curl localhost:8787/health
set -a; . ./.env; set +a
curl -H "Authorization: Bearer $NESTD_OPERATOR_SECRET" \
  -X POST localhost:8787/cell/agent/one/message -d '{"message":"hi"}'
bash scripts/nestd.sh cell list        # thin CLI, daemon client
bash scripts/test-cmds.sh              # every cmd, PASS/FAIL
bash scripts/fleet-soak.sh             # 3 nodes, 10k cells, 2k WS
```


## Concept map (familiar shape, own names)

| Concept you may know | nestd |
|---|---|
| Durable Object | cell — named actor, own state/alarm/inbox |
| Worker | worker code in Docker guest (JS/Python/Wasm) |
| KV | `nestd_kv` (+ fast ETS write-back) |
| Queue | `nestd_queue` (retry, DLQ, batch) |
| D1 / SQLite | `nestd_sql` + `nestd_sqlite` pool |
| R2 / S3 | objects + SeaweedFS bucket backend |
| Workflows / Cron | `nestd_workflow` / `nestd_cron` |
| Hibernating WebSockets | WS park/wake, cell shed while socket held |
| Wrangler-style CLI | `nestd` CLI + thin client, deploy/rollback/prune |

Generic concepts only; no product API compatibility claimed.

## Examples

Agent cell (stateful, survives hibernation/takeover):
```sh
bash scripts/nestd.sh cell send agent one "remember this"
bash scripts/nestd.sh cell inspect agent one
```

Queue (push/pull/ack, DLQ on poison):
```sh
bash scripts/nestd.sh queue push jobs '{"task":"resize"}'
bash scripts/nestd.sh queue pull jobs
bash scripts/nestd.sh queue dlq jobs
```

Cron/workflow/KV/SQL via CLI:
```sh
bash scripts/nestd.sh kv put cfg feature on
bash scripts/nestd.sh sql create-table app users
bash scripts/nestd.sh sql insert app users '{"name":"jana"}'
bash scripts/nestd.sh sql select app users
bash scripts/nestd.sh deploy ./myapp && bash scripts/nestd.sh deploy rollback
```

## Honest limits

- Single-host soak proof; multi-host partition behaviour unproven.
- Cell state files on shared store in soak; bucket carries
  ownership/lease/proven-state CAS, not every cell byte yet.
- CLI escript boot ~350 ms on Jana host; thin client ~114-123 ms.
- SQL generic table API is not a full SQL engine; sqlite pool is
  the real-engine path. Snapshot/WS still optimisable.
- Not hostile multi-tenant safe; auth default-on is a boundary,
  not a sandbox. Trademark clearance for "nestd" still pending.
- Benchmarks local/similar-workload, not same-host vs celld.

## Roadmap (engine only)

1. Multi-host fleet partition/fault soak on real hosts.
2. Bucket-resident cell state + group-commit tuning vs cloud S3.
3. SQL engine depth (tx/index/statement cache), WS/snapshot speed.
4. Security audit, peer mTLS rotation, signed releases/SBOM.
5. Packaging: .deb/systemd, GHCR image. No UI.

## Ubuntu install

```sh
sudo apt-get update
sudo apt-get install -y erlang docker.io docker-compose-v2 curl sqlite3 nodejs python3
sudo systemctl enable --now docker
```

## Run (one command: SeaweedFS + nestd)

```sh
bash scripts/run-ubuntu.sh            # docker compose up + checks
# or directly:
docker compose up --build             # seaweedfs + nestd
docker compose --profile docker-sock up --build   # + host docker.sock
curl localhost:8787/health            # open
set -a; . ./.env; set +a              # generated by run-ubuntu.sh
curl -H "Authorization: Bearer $NESTD_OPERATOR_SECRET" localhost:8787/metrics
curl -H "Authorization: Bearer $NESTD_OPERATOR_SECRET" \
  -X POST localhost:8787/cell/agent/one/message -d '{"message":"hi"}'
curl -H "Authorization: Bearer $NESTD_OPERATOR_SECRET" \
  localhost:8787/cell/agent/one/state
```

SeaweedFS (Go, `chrislusf/seaweedfs:4.59`, `weed server -s3`)
replaces MinIO: `minio/minio` was removed from Docker Hub and
quay anonymous pull returns 401. S3 endpoint http://localhost:8333,
bucket `nestd` auto-created on first admin upload. Nestd bucket
endpoint inside compose is `http://seaweedfs:8333`. Credentials: access `nestd`, secret **required**
`NESTD_BUCKET_SECRET` (no default; run-ubuntu.sh generates `.env`).

## One-command scripts (instead of manual cmds)

```sh
bash scripts/test-cmds.sh   # EVERY CLI cmd + HTTP endpoint,
                            # PASS/FAIL + ms per cmd, summary
bash scripts/bench-all.sh   # make bench + per-command latency
                            # table -> BENCHMARK-CMDS.md
                            # (+ Docker/SeaweedFS when available)
bash scripts/publish.sh --dry-run   # print publish plan
bash scripts/fleet-soak.sh # 3 nodes, 10k cells, 2k WS, kill owner
bash scripts/publish.sh             # git init/commit, gh repo
                            # create+push, tag -> release.yml
                            # opts: --repo o/n --private --tag vX
```

## Run (no compose)

```sh
make test        # compile + 205 tests + 87 parity cases
make parity      # 87/87 parity cases
make bench       # benchmark table, writes BENCHMARK.md
make run         # http://127.0.0.1:8787, ws :8788
make escript && ./bin/nestd version && ./bin/nestd diagnose
bash scripts/verify-docker.sh   # real Docker daemon proof
bash scripts/verify-bucket.sh   # real bucket CAS proof
```

Config: `nestd.yml` (see `nestd.yml.example`), `NESTD_*` env vars
override. Feature flags in `features:` section, each on/off,
disabled = typed `{error,{feature_disabled,Name}}` and its
process is not started. Env override `NESTD_FEATURE_<NAME>=off`.
Extras list: `EXTRAS.md`.

## Parity

87-item celld behaviour checklist (`PARITY.md`, `COMPARISON.md`,
`test/parity_tests.erl`): **PASS 82, BETTER 5, PARTIAL 0,
UNPROVEN 0 — matched+better 87/87 = 100%** in the locked scope.
Honest label: most cases are module-load + named-evidence checks
against the suite/soak results, not 87 independent live proofs;
`parity_tests:run()` returns an error if partial/unproven > 0.
(Ubuntu only, Docker only). Scope change in v1.0.0: microVM
backend removed entirely; container isolation is Docker;
platform item p86 is Ubuntu (proven on Ubuntu 24.04 host, CI
`ubuntu-latest` OTP 25/26). Bucket CAS proven on real SeaweedFS 4.59 (Go binary here:
diagnose/CAS If-Match+If-None-Match/output gate, see
BENCHMARK.md) and earlier on real MinIO 19/19. Container
start/exec/ports/files/pause/commit/recreate proven on real
alpine via a Podman Docker-compat API socket on the proof host
(Docker daemon install was still in progress there; same Engine
API, `scripts/verify-docker.sh` re-proves on a Docker host).

## Modules

Core: `nestd_logic`, `nestd_cell`, `nestd_router`, `nestd_fleet`,
`nestd_pressure`, `nestd_deploy`, `nestd_waker`, `nestd_sim`,
`nestd_gate`, `nestd_features`.
Services: `nestd_kv`, `nestd_queue`, `nestd_workflow`,
`nestd_cron`, `nestd_sql`, `nestd_sqlite`, `nestd_pubsub`,
`nestd_rpc`, `nestd_assets`, `nestd_multiapp`, `nestd_ws`,
`nestd_http`, `nestd_agent`, `nestd_js_worker`,
`nestd_python_worker`, `nestd_wasm`.
Container/bucket: `nestd_container`, `nestd_docker`,
`nestd_bucket_store`, `nestd_s3`, `nestd_objects`, `nestd_oci`.
Extras (flagged): `nestd_pg`, `nestd_dist`, `nestd_cell_sup`,
`nestd_hot_upgrade`, `nestd_cache`, `nestd_backpressure`,
`nestd_breaker`, `nestd_ratelimit`, `nestd_trace`.
Packages: `nestd_ltx`, `nestd_snap`, `nestd_store`,
`nestd_telemetry`, `nestd_auth`, `nestd_backup`, `nestd_json`,
`nestd_config`, `nestd_cli`.

## Dev

```sh
make test        # compile + 205 tests + 87 parity cases
make parity      # 87/87 parity cases
make bench       # benchmark table, writes BENCHMARK.md
make run         # dev daemon http://127.0.0.1:8787, ws :8788
make escript && ./bin/nestd version && ./bin/nestd diagnose
make clean
```

CI: `.github/workflows/ci.yml` (push/PR, ubuntu-latest,
OTP 25/26, test + parity + escript + compose validate +
verify-docker).

## GitHub repo + release

```sh
unzip nestd-1.3.0.zip && cd nestd
bash scripts/publish.sh --dry-run   # check plan first
bash scripts/publish.sh             # repo create+push+tag
gh run watch && gh release view v1.3.0
```

Tag push runs `.github/workflows/release.yml`: ubuntu-latest,
OTP 25, `make test`, `make parity`, escript build,
`nestd-v1.3.0.zip` + `.sha256`, GitHub Release created with
`GITHUB_TOKEN` (`contents: write`). Tag must match `vsn` in
`src/nestd.app.src`. Manual check: `gh release view v1.3.0`.

## Final release

Scope closed at 1.0.0, optimisation release 1.2.0: see RELEASE.md, ISSUES.md, FUTURE.md,
CHANGELOG.md. No further updates in this scope.

## License

Apache-2.0, BlackLoverTech. See LICENSE.

## v1.1.0 optimisation (kept in 1.2.0)

Daemon-client CLI: with the daemon running, `nestd <cmd>` executes
inside it via `POST /operator/cli` (no app start per command);
standalone fallback when unreachable. For <100 ms commands use the
thin client (no Erlang VM boot):

```bash
bash scripts/nestd-fast.sh kv get ns key
bash scripts/nestd-fast.sh cell list
```

SQL append-log + ETS cache, pooled sqlite3 (WAL), parallel
snapshot chunks, exclusive-create CAS, WS/router fast path.
Before/after numbers: CHANGELOG.md, BENCHMARK.md, BENCHMARK-CMDS.md.

## v1.2.0 engine

- Fleet soak: `bash scripts/fleet-soak.sh` — 3 peer nodes, shared
  SeaweedFS bucket, 10,000 cells, 2,000 WS, owner killed,
  takeover epoch 1→2, acked writes present (SOAK.md).
- Group-commit output gate: replies per cell+epoch coalesce,
  one bucket proof releases the batch.
- Thin CLI default: `bash scripts/nestd.sh <cmd>` (single python3
  process, HMAC-signed, escript fallback).
- SQL `insert_batch/3` (one lock + one log append) + sqlite pool
  of 4 persistent ports (WAL parallel readers).
- Auth default-on (above), HTTP/WS fuzz hardening (header/frame
  caps, malformed input never kills daemon), egress deny tests.

## Production (1.3.0)

One gate before deploy: `bash scripts/prod-check.sh`
(test + parity + test-cmds + chaos + backup drill + upgrade
compat + partition soak + compose prod config + bench).

- RBAC: data < operator < admin tokens
  (`NESTD_DATA_TOKEN`/`NESTD_OPERATOR_TOKEN`/`NESTD_ADMIN_TOKEN`),
  legacy operator-secret HMAC = admin. 401 unauth, 403 wrong role.
- TLS termination: `NESTD_TLS_PORT` + cert + key (all or none,
  fail-closed), full API over TLS 1.2/1.3.
- Queue ack/nack require per-delivery token from pull.
- Compose prod: `docker compose --profile prod up --build`
  (secrets required, 127.0.0.1 only, read-only, cap-drop ALL,
  limits, healthcheck, restart unless-stopped).
- systemd: `sudo bash scripts/install-systemd.sh`, edit
  `/etc/nestd/nestd.env`, `systemctl enable --now nestd`.
- Bucket qualify first: `bash scripts/verify-bucket.sh`.
