# Nestd per-command benchmark

Host: Linux 7.0.0-58-generic x86_64, OTP 25, date 2026-12-22T12:07:05Z.
Daemon cmds run via operator API (VM boot only, no app
start); standalone cmds start their own app. HTTP timings
are against the running daemon. Core table: BENCHMARK.md.

| command | median ms | runs | status |
|---|---:|---:|---|
| help | 228 | 3 | ok |
| version | 279 | 3 | ok |
| diagnose (daemon) | 285 | 3 | ok |
| alarms (daemon) | 222 | 3 | ok |
| http health | 10 | 3 | ok |
| http metrics | 10 | 3 | ok |
| http cell message | 11 | 3 | ok |
| http cell state | 10 | 3 | ok |
| cell send | 244 | 3 | ok |
| cell list | 255 | 3 | ok |
| cell inspect | 224 | 3 | ok |
| logs (daemon) | 265 | 3 | ok |
| deploy <dir> gen1 | 599 | 1 | ok |
| deploy <dir> gen2 | 573 | 1 | ok |
| deploy current (daemon) | 225 | 3 | ok |
| deploy list (daemon) | 263 | 3 | ok |
| deploy rollback | 502 | 1 | ok |
| deploy prune | 509 | 1 | ok |
| kv put (daemon) | 218 | 3 | ok |
| kv get (daemon) | 262 | 3 | ok |
| kv list (daemon) | 220 | 3 | ok |
| kv delete | 498 | 1 | ok |
| queue push (daemon) | 264 | 3 | ok |
| queue pull (daemon) | 263 | 3 | ok |
| queue ack | 520 | 1 | ok |
| queue nack | 505 | 1 | ok |
| queue dlq (daemon) | 261 | 3 | ok |
| sql create-table | 557 | 1 | ok |
| sql insert (daemon) | 224 | 3 | ok |
| sql select (daemon) | 264 | 3 | ok |
| sql tables (daemon) | 270 | 3 | ok |
| object put (daemon) | 288 | 3 | ok |
| object get (daemon) | 229 | 3 | ok |
| object head (daemon) | 258 | 3 | ok |
| object list (daemon) | 243 | 3 | ok |
| object delete | 549 | 1 | ok |
| backup | 594 | 1 | ok |
| backup restore | 789 | 1 | ok |
| cell delete | 590 | 1 | ok |
| cell gc (daemon) | 257 | 3 | ok |
| kv get (fast.sh) | 89 | 3 | rc=1 |
| version (fast.sh) | 86 | 3 | ok |
| docker | - | 0 | skip: daemon not available |
| seaweedfs s3 root | - | 0 | skip: not reachable on :8333 |
