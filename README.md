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

Version **1.4.0** · tests **227** (18 suites in
`make test`) **+ 87 parity cases (87/87)** · test-cmds **62/62** ·
fleet soak **3 nodes / 10,000 cells / 2,000 WS / owner-kill
takeover** (SOAK.md) · separate per-subsystem suite
`scripts/test-separate.sh` **20/20 PASS** (+ SeaweedFS SKIP
without endpoint; see Tests).

## What nestd is — and is not

Nestd is a **clean-room Erlang port/reimplementation of the celld
idea**: many named stateful units, cheap when idle, one owner at a
time, durability proven before replying, nodes sharing one bucket
with no control plane. It is **not a fork** of celld: no copied
code, docs, branding, or product API surface — generic concepts
only (worker, object, queue, workflow, KV, cron, alarm, snapshot,
container), own names, formats, and packages.

- **No Cloudflare Workers / Wrangler compatibility.** No Workers
  API, no `wrangler.toml`, no Durable Objects API surface. The
  CLI, HTTP API, and config (`nestd.yml`) are nestd's own.
- **Guest Docker workers.** Worker code (JS/Python/Wasm) runs
  isolated in Docker guest images with deny-by-default egress;
  the daemon never executes untrusted code in-process and ships
  no V8/JS engine.
- **Engine only.** No UI/dashboard. Surfaces are CLI, HTTP/JSON,
  WebSocket, and the Erlang API.
- **Ubuntu + Docker only**, self-hosted, no phone-home.

| | celld 0.6.3 (archived) | nestd 1.4.0 |
|---|---|---|
| Language / runtime | Rust + V8 isolates | Erlang/OTP actors, no V8 in daemon |
| Unit | Durable Object (named, SQLite, alarm, WS hibernation) | cell (named `gen_statem`, SQLite/file state, alarm, hibernation ~792 B) |
| Worker code | JS/Wasm/Python in daemon/guest | JS/Python/Wasm in Docker guest images |
| Ownership | bucket conditional write + epoch fencing | same concept: SeaweedFS S3 CAS + epoch, stale writers fenced |
| Durability | output gate, bucket/fleet proof | output gate + group commit (100 replies / 1 proof), bucket proof |
| Fleet | nodes sharing one bucket, no control plane | same shape, 3-node soak proven, no phone-home |
| Services | KV, Queues, D1, R2, Workflows, Cron, assets | KV, queue, SQL/SQLite, objects, workflow, cron, assets, pubsub, RPC |
| Warm request | p50 1.1 ms / p99 7 ms (published) | p50 0.632 ms (Jana's Ubuntu machine, OTP 27; p99 19.9 ms local fsync store 2026-12-22; not same-host comparable) |
| Density | ~1,000 resident / 8 GB node (sizing) | 1,000 resident ≈ 51 MB proc mem; 10,000 cells in soak |
| Auth | operator API mostly unauthenticated (beta) | operator + data API auth ON by default, fail closed |
| Scope | Linux/macOS, Cloudflare API compat | Ubuntu only, Docker only, own API, engine only (no UI) |

Parity checklist: 87/87 in locked scope (PARITY.md, COMPARISON.md).
Benchmarks are local/similar-workload, not same-host side-by-side;
see BENCHMARK.md for honest labels.

## Why Erlang

A cell is literally an actor, so OTP is the advantage, not a port
target:

- **Mailbox serialisation** removes in-cell races — one message at
  a time per cell, no locks in user state.
- **Supervision** restarts one crashed cell without touching
  neighbours; per-cell isolation is built in, not rebuilt.
  Resident cells run under a per-cell `nestd_cell_sup`
  supervisor (transient by default, `cell_supervision` config):
  an abnormal crash restarts from persisted state and the new
  pid becomes the routed pid; planned stops (idle, shed,
  self-fence) do not restart and leave no supervisor behind.
  First-touch activation is asynchronous: concurrent callers
  for one cell coalesce onto a single activation, other cells
  are never blocked by a slow constructor, and the caller talks
  to the cell pid directly. Shed/delete during a pending
  activation cancel or wait cleanly -- a deleted cell never
  resurrects, queued senders get `{error, {cell_deleted, _}}`.
  Resident + pending + restarting cells count toward
  `max_resident_cells`; activating beyond it sheds LRU cells.
- **Hibernation** makes idle cells ~792–808 bytes, so 10,000 named
  cells on one node is ordinary.
- **pg, hot upgrade, backpressure, distribution** come from OTP
  (pubsub presence, code_change, shed, peer routing) instead of
  being reimplemented.
- **Pure logic core** (`nestd_logic`) + simulation/model checking
  (`nestd_sim`, `nestd_model_check`, `spec/nestd.tla`) for the
  ownership/gate state machine, separate from I/O.
- Zero external Erlang dependencies: `erlc` + OTP stdlib
  (`kernel/stdlib/crypto/inets/ssl`) builds the whole daemon.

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

## All features

Surface key: **CLI** = `bash scripts/nestd.sh …` (thin client,
escript fallback), **HTTP** = JSON API on :8787 (WS :8788),
**Erlang** = module API inside/against the daemon. Examples for
every row are in [How to use](#how-to-use-every-subsystem).

| Subsystem | What it does | Surface |
|---|---|---|
| Cell | Named `gen_statem` actor: persisted state (incremental delta records + snapshot compaction, `cell_delta_compact_after`), inbox, alarm, hibernation, constructor rerun, delete/GC | CLI, HTTP, Erlang `nestd_router` |
| Fleet | Node lease, cell ownership claim/renew/release, epoch fencing, self-fence on loss, takeover | HTTP owner lookup, Erlang `nestd_fleet`, soak script |
| Bucket CAS | Conditional-write ownership/proof store (SeaweedFS S3, If-Match/If-None-Match); local fsync store fallback | Erlang `nestd_store`/`nestd_bucket_store`, `verify-bucket.sh`, `diagnose` |
| Output gate | Reply released only after durability proof + ownership epoch re-read; group commit coalesces replies per cell+epoch | Erlang `nestd_gate` (internal to cell replies) |
| KV | Namespaces, TTL, cursor pagination, versioned LWW replication, corrupt = typed error | CLI, HTTP, Erlang `nestd_kv` |
| Queue | Push/pull/batch, per-delivery ack/nack token, retry, DLQ on poison | CLI, HTTP, Erlang `nestd_queue` |
| SQL | Generic table API (append-log + ETS cache, insert_batch, index, tx) + pooled real `sqlite3` (WAL) | CLI, HTTP, Erlang `nestd_sql`/`nestd_sqlite` |
| Objects | Bucket/key put/get/range/head/list/delete, multipart upload | CLI, Erlang `nestd_objects` |
| Workflow | Durable named step lists, `{sleep,Ms}`, `{wait_event,Name[,Timeout]}`, signals buffered, resume on restart | Erlang `nestd_workflow` |
| Cron | Interval + 5-field cron expression, fires message to a cell, single-runner guard | Erlang `nestd_cron` |
| Alarm | Per-cell alarm + fleet waker hints, wake hibernated cell, survives restart | CLI `alarms`, Erlang `nestd_router:set_alarm/3`, `nestd_waker` |
| Pubsub | Topic publish + `pg` presence/subscribe | HTTP publish, Erlang `nestd_pubsub` |
| RPC | Cell-to-cell call via named bindings (`rpc_bindings`), timeout, circuit breaker on HTTP path | HTTP, Erlang `nestd_rpc` |
| WebSocket | RFC6455 on :8788, `/ws/:class/:id`, park/wake (cell shed while socket held), origin + auth checks | WS |
| HTTP | HTTP/1.1 JSON API, strict request grammar, header/body caps, rate limit + backpressure shed, paged cell state | HTTP |
| Auth | Auth ON by default, fail closed; HMAC-signed operator requests (30 s window, nonce replay guard) or Bearer | env/config, all surfaces |
| RBAC | Roles data < operator < admin, distinct tokens, 401 unauthenticated / 403 wrong role | env/config, HTTP + operator CLI |
| TLS | TLS 1.2/1.3 termination, same API/auth as HTTP, all-three-or-none config, fail closed | env/config |
| Deploy | App-dir bundle (must contain `nestd.yml`) → tar in store, CAS generation flip, rollback, list, prune | CLI, HTTP current |
| Backup | Store backup + restore to a directory, backup drill script | CLI (admin), Erlang `nestd_backup` |
| Container | Docker-only sandbox: start/stop/destroy/exec/ports/files/pause/sleep/wake/snapshot, hardened defaults, deny-egress allowlist | Erlang `nestd_container`, `verify-docker.sh` |
| Agent | Agent loop: cell holds transcript, OpenAI-compatible model endpoint, mock mode, streaming, turn budget, tool exec in container | Erlang `nestd_agent`, `example-agent.sh` |
| Workers | JS/Python/Wasm handler registry + dispatch into Docker guest (local executor for dev/tests), worker pool | Erlang `nestd_js_worker`/`nestd_python_worker`/`nestd_wasm`/`nestd_worker` |
| Assets | Static files from `assets_dir`, content types, traversal/symlink guard, open (no auth) | HTTP `GET /assets/*` |
| Multiapp | Same cell id isolated per app (`apps/<app>/…` keys) | Erlang `nestd_multiapp` |
| Secrets | Secret store with rotation/grace window, AES-256-GCM at rest when `NESTD_SECRET_KEY` set, env expansion + redaction | Erlang `nestd_secrets`, env |
| Config | `nestd.yml` (strict keys) + `NESTD_*` env override + feature flags (`features:`, `NESTD_FEATURE_<NAME>=off`) | file/env |
| CLI | Thin daemon client (`POST /operator/cli`, no VM boot per command), escript standalone fallback, fast python client | `scripts/nestd.sh`, `bin/nestd` |
| Extras (flagged) | pg, dist/peer routing, hot upgrade, cache, telemetry/metrics, backpressure, breaker, ratelimit, tracing/OTLP, LTX/snapshot/parquet packages (resident cells run under per-cell `nestd_cell_sup` supervisors: abnormal crash restarts from persisted state, planned stops do not restart and leave no supervisor; resident cap `max_resident_cells` enforced with LRU shed, pending activations count toward it) | Erlang, `EXTRAS.md` |

## Quickstart

```sh
bash scripts/run-ubuntu.sh     # SeaweedFS + nestd, secrets in .env (0600)
curl localhost:8787/health     # open, no auth
set -a; . ./.env; set +a
# Data routes take the DATA token (not the operator secret):
curl -H "Authorization: Bearer $NESTD_DATA_TOKEN" \
  -X POST localhost:8787/cell/agent/one/message -d '{"message":"hi"}'
curl -H "Authorization: Bearer $NESTD_DATA_TOKEN" \
  localhost:8787/cell/agent/one/state
bash scripts/nestd.sh cell list        # thin CLI, daemon client
bash scripts/example-agent.sh          # agent cell + queue + KV + SQL
bash scripts/test-cmds.sh              # every CLI cmd + HTTP endpoint
```

No compose (local dev daemon, secrets via env — distinct, ≥16
chars, or boot fails closed):

```sh
export NESTD_OPERATOR_SECRET="$(openssl rand -hex 32)"
export NESTD_DATA_TOKEN="$(openssl rand -hex 32)"
export NESTD_OPERATOR_TOKEN="$(openssl rand -hex 32)"
export NESTD_ADMIN_TOKEN="$(openssl rand -hex 32)"
make run                       # http://127.0.0.1:8787, ws :8788
# in another shell, same env exported:
bash scripts/nestd.sh cell send agent one "remember this"
bash scripts/nestd.sh diagnose
```

## Auth and RBAC (read this before curling)

Auth is **on by default** for the operator API and the data API;
only `/health` (and `/.well-known/nestd/health`) and `/assets/*`
are open. Credentials must be **distinct and ≥16 chars** or boot
fails closed. Missing/invalid credential → `401`; valid
credential, insufficient role → `403` with `required_role`.

| Credential | Role | Works on |
|---|---|---|
| `NESTD_DATA_TOKEN` | data | Bearer/WS data routes: cell, KV, queue, pubsub, RPC, SQL |
| `NESTD_OPERATOR_TOKEN` | operator | data routes + `/metrics`, `/fleet/*`, `/deploy/*`, `/operator/status`, non-destructive operator CLI |
| `NESTD_ADMIN_TOKEN` | admin | everything, incl. destructive operator CLI (backup/restore, deploy, deploy rollback/prune, cell delete/gc) |
| `NESTD_OPERATOR_SECRET` | admin (legacy HMAC) | signs operator CLI requests only (`x-nestd-ts/nonce/signature`); the CLI uses it automatically. It is **not** a data-route Bearer when a data token is set |

Fallback (documented, avoid in prod): with no `NESTD_DATA_TOKEN`
set, the operator secret also works as the data Bearer, but
operator CLI path args (backup/restore/deploy) are then
restricted to the store dir. Compose/`run-ubuntu.sh` always set
both, distinct. If no operator secret env is set, one is
generated at `<store_dir>/operator.secret` (0600) on first boot.
Explicit opt-outs, local dev only: `NESTD_OPERATOR_AUTH=off`,
`NESTD_DATA_AUTH=off`.

HMAC signing (`x-nestd-ts/nonce/signature`) covers
`Method\nPath+Query\nTimestamp\nNonce\nNodeId\nSHA256(Body)`
(hex): clients must sign the full path including the query
string and the target node's id as audience (read it from the
unauthenticated `/.well-known/nestd/health`), so a captured
request cannot be replayed against another node. That only
helps with a **unique `node_id` per node** — the default
`node1` everywhere makes every audience identical, so set
`node_id` explicitly in multi-node deployments. Requests with
no usable credential are rejected from the headers before the
body is read, and total in-flight body bytes are bounded by
`max_inflight_body_bytes` (default 256MiB, excess → 503).

In the examples below: `DATA="Authorization: Bearer $NESTD_DATA_TOKEN"`,
`OPER="Authorization: Bearer $NESTD_OPERATOR_TOKEN"`,
`B=http://127.0.0.1:8787`. CLI examples need the daemon running
(thin client) or fall back to standalone escript; the CLI signs
with `NESTD_OPERATOR_SECRET` (or the generated secret file).

## How to use (every subsystem)

### Cell, logs, alarm

```sh
bash scripts/nestd.sh cell send agent one "remember this"
bash scripts/nestd.sh cell list
bash scripts/nestd.sh cell inspect agent one
bash scripts/nestd.sh logs agent one
bash scripts/nestd.sh alarms                 # waker hints
bash scripts/nestd.sh cell delete agent one  # admin, irreversible
bash scripts/nestd.sh cell gc --dry-run      # admin, list superseded epoch keys

curl -H "$DATA" -X POST $B/cell/agent/one/message -d '{"message":"hi"}'
curl -H "$DATA" "$B/cell/agent/one/state?offset=0&limit=100"
```

```erlang
{ok, _State} = nestd_router:send("agent", "one", <<"hi">>).
{ok, _State} = nestd_router:get_state("agent", "one").
ok = nestd_router:set_alarm("agent", "one", 60000).  % wake in 60 s
nestd_router:list_resident().
```

### Fleet, bucket CAS, output gate

```sh
bash scripts/nestd.sh diagnose        # local CAS probe, docker, features, lease
bash scripts/verify-bucket.sh         # real SeaweedFS bucket CAS proof
bash scripts/fleet-soak.sh            # 3 nodes, 10k cells, 2k WS, kill owner
curl -H "$OPER" $B/fleet/owner/agent/one   # {"node":...,"epoch":...}
curl -H "$OPER" $B/metrics
curl $B/health                        # open: status/service/version/node
```

```erlang
{ok, 1} = nestd_store:put_cas("cells/agent/one/own.json", #{epoch => 1}, none).
{error, conflict} = nestd_store:put_cas("cells/agent/one/own.json", #{epoch => 2}, none).
{ok, _Rec} = nestd_fleet:owner("agent", "one").
%% Gate: reply released only after proof + epoch re-read match.
{ok, reply} = nestd_gate:release_after_proven(reply,
    #{proof => fun() -> ok end, epoch => e1,
      ownership => fun() -> {ok, e1} end}).
```

Bucket fleet mode is config, not code: `store_backend: bucket`
plus `bucket_endpoint/bucket/bucket_access/bucket_secret/
bucket_region` in `nestd.yml`, or the `NESTD_BUCKET_*` env vars
(compose sets these against SeaweedFS).

### KV

```sh
bash scripts/nestd.sh kv put cfg feature on
bash scripts/nestd.sh kv get cfg feature
bash scripts/nestd.sh kv list cfg
bash scripts/nestd.sh kv delete cfg feature

curl -H "$DATA" -X PUT $B/kv/cfg/feature -d '{"value":"on"}'
curl -H "$DATA" $B/kv/cfg/feature
curl -H "$DATA" -X DELETE $B/kv/cfg/feature
```

```erlang
ok = nestd_kv:put("cfg", "feature", <<"on">>).
ok = nestd_kv:put("cfg", "session", <<"x">>, 3600).  % TTL seconds
{ok, <<"on">>} = nestd_kv:get("cfg", "feature").
{ok, _Keys, _NextCursor} = nestd_kv:list_page("cfg", none, 1000).
```

### Queue (ack/nack need the delivery token from pull)

```sh
bash scripts/nestd.sh queue push jobs '{"task":"resize"}'
bash scripts/nestd.sh queue pull jobs
# pull prints {Id, Body, DeliveryToken}; ack/nack require it:
bash scripts/nestd.sh queue ack jobs <id> <delivery_token>
bash scripts/nestd.sh queue nack jobs <id> <delivery_token>
bash scripts/nestd.sh queue dlq jobs

curl -H "$DATA" -X POST $B/queue/jobs/push -d '{"message":"resize"}'
curl -H "$DATA" -X POST $B/queue/jobs/pull -d '{}'
# -> {"id":1,"message":"resize","delivery_token":"..."}
curl -H "$DATA" -X POST $B/queue/jobs/ack \
  -d '{"id":1,"delivery_token":"<from pull>"}'
curl -H "$DATA" -X POST $B/queue/jobs/nack \
  -d '{"id":1,"delivery_token":"<from pull>"}'
```

Missing token → `400 delivery_token_required`; stale/foreign
token → `409`; unknown id → `404`. Poison messages land in the
DLQ after max attempts.

### SQL (create the table first; HTTP insert/select only)

```sh
bash scripts/nestd.sh sql create-table app users
bash scripts/nestd.sh sql insert app users '{"name":"jana"}'
bash scripts/nestd.sh sql select app users
bash scripts/nestd.sh sql tables app

curl -H "$DATA" -X POST $B/sql/app/users -d '{"name":"jana"}'
curl -H "$DATA" $B/sql/app/users
```

```erlang
{ok, _} = nestd_sql:insert_batch("app", "users", [#{<<"name">> => <<"a">>}]).
%% Real engine path: pooled sqlite3 (WAL), operator-trusted SQL only.
nestd_sqlite:available().
nestd_sqlite:query("app.db", "select 1").
```

The generic table API is not a full SQL engine; `nestd_sqlite`
is the real-engine path.

### Objects

```sh
bash scripts/nestd.sh object put media hello.txt "hello nestd"
bash scripts/nestd.sh object get media hello.txt
bash scripts/nestd.sh object head media hello.txt
bash scripts/nestd.sh object list media
bash scripts/nestd.sh object delete media hello.txt
```

```erlang
{ok, _Meta} = nestd_objects:put("media", "hello.txt", <<"hello">>).
{ok, <<"hello">>} = nestd_objects:get("media", "hello.txt").
{ok, _Range} = nestd_objects:get_range("media", "hello.txt", {0, 4}).
%% Multipart: create_multipart/2, upload_part/5, list_parts/3,
%% complete_multipart/4, abort_multipart/3.
```

### Workflow, cron, pubsub, RPC

No CLI/HTTP for workflow/cron (Erlang API); pubsub publish and
RPC call are HTTP, subscribe/bindings are Erlang/config.

```erlang
ok = nestd_workflow:start(w1, [step_a, {sleep, 5000},
                               {wait_event, approved}, step_b]).
ok = nestd_workflow:step_done(w1).
ok = nestd_workflow:signal(w1, approved, <<"yes">>).
nestd_workflow:status(w1).

ok = nestd_cron:add(c1, 60000, "agent", "one", <<"tick">>).   % interval ms
ok = nestd_cron:add_expr(c2, "*/5 * * * *", "agent", "one", <<"tick">>).
nestd_cron:list().
ok = nestd_cron:remove(c1).

ok = nestd_pubsub:subscribe("room1").       % this process receives
{ok, _Delivered} = nestd_pubsub:publish("room1", <<"yo">>).
nestd_pubsub:presence("room1").

%% RPC bindings: app env rpc_bindings = #{"chat" => "agent"}.
{ok, _State} = nestd_rpc:call("chat", "one", <<"hi">>).
{ok, _State} = nestd_rpc:call_cell("agent", "one", <<"hi">>).
```

```sh
curl -H "$DATA" -X POST $B/pubsub/room1/publish -d '{"message":"yo"}'
curl -H "$DATA" -X POST $B/rpc/chat/one -d '{"message":"hi"}'
# unknown binding -> 502 rpc_error; set rpc_bindings in config first
```

### WebSocket

WS is a separate listener on :8788, path `/ws/:class/:id`. The
cell is activated then shed (parked) while the socket is held; a
frame wakes it and the reply echoes cell state. Auth: Bearer
header (any role token), or `?token=` for browser compat.
Browser `Origin` must match `Host` or the `NESTD_WS_ORIGINS`
allowlist.

```js
const ws = new WebSocket(
  "ws://127.0.0.1:8788/ws/agent/one?token=" + DATA_TOKEN);
ws.onopen = () => ws.send("hello-ws");
ws.onmessage = (e) => console.log(e.data);
```

### Deploy, backup

Deploy takes an app directory that **must contain `nestd.yml`**
(the manifest); a missing dir/manifest keeps the old generation.

```sh
bash scripts/nestd.sh deploy ./myapp        # admin
bash scripts/nestd.sh deploy current
bash scripts/nestd.sh deploy list
bash scripts/nestd.sh deploy rollback       # admin
bash scripts/nestd.sh deploy prune 3        # admin, keep 3 generations
curl -H "$OPER" $B/deploy/current           # {"generation":N}

bash scripts/nestd.sh backup /path/to/backup.tar            # admin
bash scripts/nestd.sh backup restore /path/to/backup.tar /path/to/dir
bash scripts/backup-drill.sh
```

### Container, workers, agent

Docker daemon required (`bash scripts/verify-docker.sh` proves
the real daemon path). Defaults: `network_mode none`, cap-drop
ALL, no-new-privileges, pids limit, ports on 127.0.0.1, egress
deny-by-default allowlist (private/metadata ranges always
denied). Binds/cap_add/host networking/docker socket need the
operator flag. Fake backend is tests-only
(`NESTD_ALLOW_FAKE=1`), refused otherwise.

```erlang
{ok, _} = nestd_container:start("worker1",
              #{class => "agent", image => "alpine:latest"}).
{ok, _Out} = nestd_container:exec("worker1", "echo hi").
ok = nestd_container:pause("worker1").      % sleep/1 = pause
ok = nestd_container:wake("worker1").
{ok, _Snap} = nestd_container:snapshot("worker1").
ok = nestd_container:stop("worker1").
ok = nestd_container:destroy("worker1").
nestd_container:status("worker1").
nestd_container:list().

%% Agent: cell transcript + model endpoint (mock = dev/tests).
{ok, _Reply} = nestd_agent:run_turn(
    #{mode => mock, max_turns => 10}, "agent", "one", <<"plan">>).
{ok, _Reply2} = nestd_agent:run_turn_stream(
    #{mode => mock, max_turns => 10}, "agent", "one", <<"plan">>,
    fun({chunk, C}) -> io:format("~s", [C]);
       ({done, _}) -> io:format("~n") end).
%% Live: #{mode => live, endpoint => ..., api_key => ...,
%%         model => ..., container => "worker1"}.
```

JS/Python/Wasm handlers register and dispatch through
`nestd_js_worker`, `nestd_python_worker`, `nestd_wasm` into the
Docker guest (local node/python3 executor only for dev/tests);
see `EXTRAS.md` and the v4a/v4b suites.

### Assets, multiapp

```sh
curl $B/assets/index.html        # open; files from assets_dir (default assets/)
```

```erlang
{ok, _State} = nestd_multiapp:send("app1", "agent", "one", <<"hi">>).
{ok, _State2} = nestd_multiapp:get_state("app1", "agent", "one").
nestd_multiapp:list_apps().      % same cell id, isolated per app
```

### Secrets, config, feature flags

```erlang
%% AES-256-GCM at rest when NESTD_SECRET_KEY is set (plain +
%% encrypted=false in metadata otherwise — set the key).
{ok, 1} = nestd_secrets:put("api_key", <<"value">>).
{ok, _V} = nestd_secrets:get("api_key").
{ok, 2} = nestd_secrets:rotate("api_key", <<"new-value">>).
nestd_secrets:diagnose().        % counts/flags, never values
```

```yaml
# nestd.yml (see nestd.yml.example; NESTD_* env wins over file)
http_port: 8787
ws_port: 8788
store_dir: data
idle_ms: 60000
lease_ttl_ms: 10000
assets_dir: assets
node_id: node1
container_backend: docker
features:
  pg: on
  telemetry: on
  container: on
```

Feature flags: `pg dist supervision hot_upgrade cache telemetry
backpressure breaker ratelimit tracing container`, each on/off
in `features:` or `NESTD_FEATURE_<NAME>=off`. Disabled = typed
`{error,{feature_disabled,Name}}` and its process is not started.
Unknown config keys are rejected (strict validation).

### TLS

All three or none — partial config fails boot. Same API and
auth/RBAC as plain HTTP, TLS 1.2/1.3, bind follows `NESTD_BIND`
(127.0.0.1 by default).

```sh
export NESTD_TLS_PORT=8789
export NESTD_TLS_CERT_FILE=/path/to/cert.pem
export NESTD_TLS_KEY_FILE=/path/to/key.pem
make run
curl -k -H "$DATA" https://127.0.0.1:8789/cell/agent/one/state
```

### CLI reference

`bash scripts/nestd.sh help` (same text as `nestd_cli:help/0`):

```text
usage: nestd <command>
  dev | diagnose | alarms
  cell send <class> <id> <msg> | cell list | cell inspect <class> <id>
  logs <class> <id>
  deploy <dir> | deploy current | deploy rollback | deploy list | deploy prune <keep>
  cell delete <class> <id> | cell gc --dry-run | version
  kv get <ns> <key> | kv put <ns> <key> <value> | kv delete <ns> <key> | kv list <ns>
  queue push <q> <msg> | queue pull <q> | queue ack <q> <id> <delivery_token> | queue nack <q> <id> <delivery_token> | queue dlq <q>
  sql tables <db> | sql create-table <db> <table> | sql select <db> <table> | sql insert <db> <table> <json>
  object put <bucket> <key> <text> | object get <bucket> <key> | object head <bucket> <key> | object list <bucket> | object delete <bucket> <key>
  backup <file> | backup restore <file> <dir>
```

With the daemon running, commands execute inside it via
`POST /operator/cli` (HMAC-signed; destructive commands need
admin). Standalone fallback (own app start) only when the daemon
is unreachable; `NESTD_DAEMON=0` forces standalone. For <100 ms
commands use the thin client directly:
`bash scripts/nestd-fast.sh kv get cfg feature`.
Escript: `make escript && ./bin/nestd version && ./bin/nestd diagnose`.

HTTP routes (complete): `GET /health`,
`GET /.well-known/nestd/health`, `GET /metrics` (operator),
`GET /assets/*` (open), `POST /cell/:class/:id/message`,
`GET /cell/:class/:id/state`, `PUT|GET|DELETE /kv/:ns/:key`,
`POST /queue/:name/push|pull|ack|nack`,
`POST /pubsub/:topic/publish`, `POST /rpc/:binding/:id`,
`POST|GET /sql/:db/:table`, `GET /fleet/owner/:class/:id`
(operator), `GET /deploy/current` (operator),
`POST /operator/cli` + `/operator/status` (operator/admin).

## Tests

Counts are from the files, not marketing:

- `make test` — compile + **227 tests** across 18 suites
  (`nestd_tests` 14, v2 19, v3 6, v4a 15, v4b 13, v4c 25, v4d 15,
  v5a 12, v5b 2, v6 21, v7 6, v8 7, v9 7, v10 14, v11 22, v12 16,
  conformance 7, slicea 6) **+ 87 parity cases**.
- `make parity` — 87/87 (PASS 82, BETTER 5, PARTIAL 0,
  UNPROVEN 0) in locked scope. Honest label: most cases are
  module-load + named-evidence checks against the suite/soak
  results, not 87 independent live proofs.
- `bash scripts/test-cmds.sh` — **62 cases**, every CLI command +
  HTTP endpoint, PASS/FAIL + ms per case, isolated temp store.
- `bash scripts/test-separate.sh [name ...]` — **20/20 PASS**
  (2026-12-22, this host; SeaweedFS row SKIP without endpoint):
  larger separate test per subsystem, fresh Erlang process +
  fresh store dir + fresh ports per row, scale/stress/restart/
  corrupt checks in `test/nestd_sep_*_tests.erl`. 20 rows
  (cell, kv, kv-fast, queue, sql, objects, workflow, cron-alarm,
  pubsub, rpc, ws, http-auth-rbac-tls, deploy-backup,
  container-fake, fleet-cas-partition, config-secrets,
  cli-daemon-fast, assets-multiapp, agent-workers,
  store-ltx-snap) + a real SeaweedFS row that is **SKIP, not
  PASS**, when no bucket endpoint answers on :8333. Exit nonzero
  if any row FAILs.
- `bash scripts/prod-check.sh` — the production gate: warnings,
  test, parity, test-cmds, chaos, backup drill, upgrade compat,
  partition soak, compose prod config, bench.
- `bash scripts/fleet-soak.sh`, `scripts/chaos-check.sh`,
  `scripts/partition-soak.sh`, `scripts/verify-bucket.sh`,
  `scripts/verify-docker.sh`, `scripts/bench-all.sh`.

## Production deploy

Gate first: `bash scripts/prod-check.sh`. Qualify the bucket
first: `bash scripts/verify-bucket.sh`.

### Docker Compose (SeaweedFS + nestd)

```sh
bash scripts/run-ubuntu.sh            # generates .env secrets (0600), compose up
# or, with .env already set (secrets required, no defaults, fail closed):
docker compose up --build             # seaweedfs + nestd
docker compose --profile prod up --build        # hardened prod service
docker compose --profile docker-sock up --build # + host docker.sock
curl localhost:8787/health
```

- Secrets required and distinct, no defaults:
  `NESTD_OPERATOR_SECRET`, `NESTD_DATA_TOKEN`,
  `NESTD_BUCKET_SECRET` (plus `NESTD_OPERATOR_TOKEN` /
  `NESTD_ADMIN_TOKEN` for the prod profile). Never commit `.env`.
- **Localhost only:** every published port binds `127.0.0.1`
  (nestd 8787, WS 8788, SeaweedFS 8333; docker-sock profile
  8789/8790). Inside the container nestd binds `0.0.0.0`
  (`NESTD_BIND`) so the loopback-published ports work. Put a
  reverse proxy / TLS terminator in front for anything public;
  do not publish 0.0.0.0 directly.
- Prod profile: read-only rootfs, tmpfs /tmp, cap-drop ALL,
  no-new-privileges, CPU/memory limits, healthcheck,
  restart unless-stopped.
- SeaweedFS (Go, `chrislusf/seaweedfs:4.59`, `weed server -s3`)
  replaces MinIO: `minio/minio` was removed from Docker Hub and
  quay anonymous pull returns 401. S3 endpoint
  http://localhost:8333, bucket `nestd` auto-created on first
  admin upload; inside compose the endpoint is
  `http://seaweedfs:8333`, access key `nestd`.

### systemd (bare Ubuntu host)

```sh
make compile
sudo bash scripts/install-systemd.sh   # user nestd, /opt/nestd, unit, env file
sudoedit /etc/nestd/nestd.env          # distinct secrets >=16 chars, 0600
sudo systemctl enable --now nestd
curl localhost:8787/health
```

Unit (`deploy/nestd.service`): runs as system user `nestd`,
`EnvironmentFile=/etc/nestd/nestd.env` (template
`deploy/nestd.env.example`), `NESTD_STORE_DIR=/var/lib/nestd`,
NoNewPrivileges, PrivateTmp, ProtectSystem=strict, ProtectHome,
ReadWritePaths=/var/lib/nestd, LimitNOFILE=65536, restart
unless-stopped. Default bind is 127.0.0.1; set `NESTD_BIND`
explicitly only behind a proxy/firewall. TLS via the
`NESTD_TLS_*` trio in the env file.

### Security defaults

- Operator + data auth ON, fail closed (above); health/assets open.
- Containers: `network_mode none`, cap-drop ALL,
  no-new-privileges, pids limit, ports on 127.0.0.1; binds/
  cap_add/host networking/docker socket need operator flag.
  Fake backend refused unless `NESTD_ALLOW_FAKE=1` (tests only).
- Store puts fsync tmp+dir (0600 files, 0700 dir); cell
  activation claims bucket/local ownership (epoch), persists
  guarded, renews at TTL/3, self-fences on loss.
- Container egress deny-by-default allowlist; private/metadata
  ranges always denied.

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

Not same-host side-by-side; celld numbers are its published lab
figures, nestd numbers are this host. See BENCHMARK.md,
BENCHMARK-CMDS.md, SOAK.md.

## Honest limits and external proof

- **External proof, labelled:** bucket CAS proven on real
  SeaweedFS 4.59 (diagnose/CAS If-Match+If-None-Match/output
  gate, BENCHMARK.md) and earlier on real MinIO 19/19. Container
  start/exec/ports/files/pause/commit/recreate proven on real
  alpine via a Podman Docker-compat API socket on the proof host
  (same Engine API; `scripts/verify-docker.sh` re-proves on a
  Docker host). Fleet soak is single-host (3 peer nodes, shared
  bucket); multi-host partition behaviour is unproven.
- Cell state files on shared store in soak; bucket carries
  ownership/lease/proven-state CAS, not every cell byte yet.
- Parity 87/87 is module-load + named evidence, not 87 live
  proofs (above). Separate suite is single-host local/fake
  backends except the SeaweedFS row when an endpoint answers.
- SQL generic table API is not a full SQL engine; sqlite pool is
  the real-engine path. Snapshot/WS still optimisable. CLI
  escript boot ~350 ms on Jana's host; thin client ~114–123 ms.
- Not hostile multi-tenant safe; auth default-on is a boundary,
  not a sandbox. No external security audit yet; peer mTLS
  rotation, signed releases/SBOM, .deb packaging still future.
- Real cloud bucket (S3/GCS/Azure live proof, workload identity)
  unproven; static bucket keys via env only.
- Benchmarks local/similar-workload, not same-host vs celld.
- Trademark/domain clearance for "nestd" still pending; no
  clearance claimed.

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

## Dev

```sh
make test        # compile + 227 tests + 87 parity cases
make parity      # 87/87 parity cases
make bench       # benchmark table, writes BENCHMARK.md
make run         # dev daemon http://127.0.0.1:8787, ws :8788
make escript && ./bin/nestd version && ./bin/nestd diagnose
make check       # compile with -Wall
make clean
bash scripts/bench-all.sh     # per-command latency -> BENCHMARK-CMDS.md
bash scripts/publish.sh --dry-run
```

CI: `.github/workflows/ci.yml` (push/PR, ubuntu-latest,
OTP 25/26, test + parity + escript + compose validate +
verify-docker). Tag push runs `.github/workflows/release.yml`:
`make test`, `make parity`, escript build, `nestd-v1.4.0.zip` +
`.sha256`, GitHub Release. Tag must match `vsn` in
`src/nestd.app.src`.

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

## License

Apache-2.0, BlackLoverTech. See LICENSE.
