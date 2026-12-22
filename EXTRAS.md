# Nestd extras (beyond the 87 parity items)

OTP-native extras, each behind a feature flag in `nestd.yml`
`features:` (on/off; env `NESTD_FEATURE_<NAME>=off` wins).
Disabled = typed `{error,{feature_disabled,Name}}` from its API
and its process is not started by `nestd_sup`. These are NOT
counted in the 87 parity items. Tests: `test/nestd_v6_tests.erl`
(20 tests, incl. deepened alarms / hibernating WS / deploy
rollback / drain / rebalance / diagnose / backup / gates).

| Flag | Module | What |
|---|---|---|
| pg | nestd_pg | pg presence/pubsub cluster (join/leave/members/presence/broadcast) |
| dist | nestd_dist | Distributed Erlang routing transport; bucket CAS stays ownership authority |
| supervision | nestd_cell_sup | Per-cell restart strategy (permanent/transient/temporary, one_for_one/one_for_all/rest_for_one, intensity/period) from cell config |
| hot_upgrade | nestd_hot_upgrade | Live beam load + code_change on resident cell + old-code purge |
| cache | nestd_cache | ETS hot cache + dets durable mirror, TTL, restart-warm |
| telemetry | nestd_telemetry | /metrics counters/histogram + observer info (memory/processes/schedulers/run queue/features); disabled = 503 typed |
| backpressure | nestd_backpressure | Bounded in-flight permits per key, immediate typed shed |
| breaker | nestd_breaker | Circuit breaker closed/open/half-open per key |
| ratelimit | nestd_ratelimit | Token bucket per key (burst + refill/sec) |
| tracing | nestd_trace | Spans with span/parent ids, bounded ETS export |
| container | nestd_container | Docker container backend gate (pause/unpause/commit snapshot/restore) |
