# Nestd 1.1.0

Named stateful cells in Erlang/OTP. One cell = one actor
(`gen_statem`) with persisted state, inbox, alarm, hibernation.
**Ubuntu only. Docker only** for worker/container isolation
(Engine API over unix socket; a Podman compat socket speaks the
same API). No JS engine in the daemon, no external Erlang
dependencies: pure OTP stdlib, builds with `erlc` (rebar3 optional).

Clean-room design: generic concepts only (worker, object, queue,
workflow, KV, cron, alarm, snapshot, container). Own names,
formats, packages. No copied code or product API surface.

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
curl localhost:8787/health
curl localhost:8787/metrics           # counters + observer info
curl -X POST localhost:8787/cell/agent/one/message -d '{"message":"hi"}'
curl localhost:8787/cell/agent/one/state
```

SeaweedFS (Go, `chrislusf/seaweedfs:4.59`, `weed server -s3`)
replaces MinIO: `minio/minio` was removed from Docker Hub and
quay anonymous pull returns 401. S3 endpoint http://localhost:8333,
bucket `nestd` auto-created on first admin upload. Nestd bucket
endpoint inside compose is `http://seaweedfs:8333`. Credentials
default `nestd` / `nestd-secret-change-me`, override with
`NESTD_BUCKET_ACCESS` / `NESTD_BUCKET_SECRET`.

## One-command scripts (instead of manual cmds)

```sh
bash scripts/test-cmds.sh   # EVERY CLI cmd + HTTP endpoint,
                            # PASS/FAIL + ms per cmd, summary
bash scripts/bench-all.sh   # make bench + per-command latency
                            # table -> BENCHMARK-CMDS.md
                            # (+ Docker/SeaweedFS when available)
bash scripts/publish.sh --dry-run   # print publish plan
bash scripts/publish.sh             # git init/commit, gh repo
                            # create+push, tag -> release.yml
                            # opts: --repo o/n --private --tag vX
```

## Run (no compose)

```sh
make test        # compile + 162 tests + 87 parity cases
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
UNPROVEN 0 — matched+better 87/87 = 100%** in the locked scope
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
make test        # compile + 162 tests + 87 parity cases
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
unzip nestd-1.1.0.zip && cd nestd
bash scripts/publish.sh --dry-run   # check plan first
bash scripts/publish.sh             # repo create+push+tag
gh run watch && gh release view v1.1.0
```

Tag push runs `.github/workflows/release.yml`: ubuntu-latest,
OTP 25, `make test`, `make parity`, escript build,
`nestd-v1.1.0.zip` + `.sha256`, GitHub Release created with
`GITHUB_TOKEN` (`contents: write`). Tag must match `vsn` in
`src/nestd.app.src`. Manual check: `gh release view v1.1.0`.

## Final release

Scope closed at 1.0.0, optimisation release 1.1.0: see RELEASE.md, ISSUES.md, FUTURE.md,
CHANGELOG.md. No further updates in this scope.

## License

Apache-2.0, BlackLoverTech. See LICENSE.

## v1.1.0 optimisation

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
