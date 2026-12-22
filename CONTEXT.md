# nestd in context

## What this is

nestd is our own celld-like engine, clean-room in Erlang/OTP:
named stateful **cells** (actors with mailbox serialisation,
SQLite/file state, alarms, hibernation), a **fleet** of daemon
nodes sharing one S3 bucket, bucket **CAS + epoch fencing** so
exactly one node owns a cell, and an **output gate** that holds
replies until durability is proven. Worker code runs isolated in
Docker guest images with deny-by-default egress. Engine only —
no UI, no Cloudflare API compatibility, no JS engine in the
daemon, no control plane phoning home. Ubuntu + Docker only.

## Why Erlang

A cell is literally an OTP actor: mailbox removes in-cell races,
supervision restarts one crashed cell only, hibernation makes an
idle cell ~792 bytes, hot upgrade/pg/backpressure are native.
Measured: warm cell p50 0.176 ms, 10,000 cells + 2,000 WS across
3 nodes on one bucket, owner-kill takeover epoch 1→2 in 29 ms
with acked writes present (SOAK.md, BENCHMARK.md).

## Status (1.2.1 deep-audit pass)

- Parity vs celld feature list: 87/87 in Docker/Ubuntu scope
  (COMPARISON.md). Tests: 205 + 87 parity; test-cmds 62/62. Parity cases are mostly module-load + named evidence (honest label in PARITY.md).
- Security defaults: separate data token vs operator secret
  (>=16, distinct, fail-closed boot), hardened containers,
  ownership claim/guarded persist/self-fence, fsync store,
  127.0.0.1 binds, compose secrets required (BUGS.md audit
  table, 22 v11 regression tests).
- Fleet soak, group-commit output gate, thin CLI client,
  SQL batch/pool included.

## Honest limits

- Not hostile multi-tenant safe: one shared secret, no RBAC,
  no TLS termination in daemon (proxy in front if public).
- Soak is 3 peer nodes on one host + local SeaweedFS bucket;
  multi-host partition soak and real-cloud S3 latency unproven.
- Cell state files are node-local; bucket carries ownership,
  lease and proven state. Full bucket-resident state is future.
- Benchmarks are this-host vs celld published lab numbers, not
  same-host side-by-side.
- Trademark/domain clearance for "nestd" not done; GitHub repo
  live under coffeeinit, no clearance claimed.
- JS/Python/Wasm semantics belong to Docker guest images, not
  the daemon.

## Showcase

`bash scripts/example-agent.sh` — one agent cell: message,
state, queue job, cron/alarm shape, KV, SQL, all via the thin
CLI/HTTP with auth. Engine only.
