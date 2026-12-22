# Nestd conformance

Generic behaviour contract, checked by
`test/nestd_conformance_tests.erl` (`run() -> ok`) through
public APIs only. An implementation that passes these keeps the
semantics callers rely on, whatever the internals.

| Behaviour | Contract |
|---|---|
| Cell serialisation | Concurrent messages to one cell are applied one at a time; each lands exactly once, count and message log agree. |
| KV TTL | A value with TTL (seconds) is readable before expiry and `not_found` after; TTL 0 never expires. |
| Queue DLQ | `pull`/`nack` redelivers up to max attempts, then the message is in `dlq/1` and no longer pulled. Acked messages never redeliver. |
| Workflow | Steps complete in order via `step_done/1`; after the last step status is `completed` and further `step_done` is `{error, completed}`. |
| Cron once/stop | An interval entry fires messages to its cell; after `remove/1` no further fires occur. |
| WS frame | RFC 6455 accept-key vector matches; server frames encode/decode, masked client frames decode, partial frames are `incomplete`, extended lengths work. |
| CAS one winner | Concurrent `put_cas(Key, V, none)` creators: exactly one `{ok, 1}`, the rest `{error, conflict}`. This is the primitive fleet ownership and lease claims build on. |

Run:

```sh
mkdir -p /tmp/nestd-ebin
erlc -o /tmp/nestd-ebin src/*.erl test/nestd_conformance_tests.erl
erl -noshell -pa /tmp/nestd-ebin \
  -eval 'ok = nestd_conformance_tests:run(), halt(0).'
```

Notes: tests use unique names/keys and a fresh temp store dir,
so they can run alongside the v1/v2/v3 suites in one VM. They
start router/queue/workflow/cron only if not already running.
