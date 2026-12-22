# Nestd per-command benchmark

Host: Linux 7.0.0-58-generic x86_64, OTP 25, date 2026-12-22T12:44:20Z.
Daemon cmds run via operator API (VM boot only, no app
start); standalone cmds start their own app. HTTP timings
are against the running daemon. Core table: BENCHMARK.md.

| command | median ms | runs | status |
|---|---:|---:|---|
| help | 252 | 3 | ok |
| version | 277 | 3 | ok |
| diagnose (daemon) | 294 | 3 | ok |
| alarms (daemon) | 337 | 3 | ok |
| http health | 11 | 3 | ok |
| http metrics | 11 | 3 | ok |
| http cell message | 11 | 3 | ok |
| http cell state | 11 | 3 | ok |
| cell send | 342 | 3 | ok |
| cell list | 334 | 3 | ok |
| cell inspect | 357 | 3 | ok |
| logs (daemon) | 339 | 3 | ok |
| deploy <dir> gen1 | 640 | 1 | ok |
| deploy <dir> gen2 | 620 | 1 | ok |
| deploy current (daemon) | 456 | 3 | ok |
| deploy list (daemon) | 373 | 3 | ok |
| deploy rollback | 561 | 1 | ok |
| deploy prune | 553 | 1 | ok |
| kv put (daemon) | 361 | 3 | ok |
| kv get (daemon) | 362 | 3 | ok |
| kv list (daemon) | 360 | 3 | ok |
| kv delete | 556 | 1 | ok |
| queue push (daemon) | 364 | 3 | ok |
| queue pull (daemon) | 355 | 3 | ok |
| queue ack | 502 | 1 | ok |
| queue nack | 560 | 1 | ok |
| queue dlq (daemon) | 350 | 3 | ok |
| sql create-table | 546 | 1 | ok |
| sql insert (daemon) | 365 | 3 | ok |
| sql select (daemon) | 356 | 3 | ok |
| sql tables (daemon) | 378 | 3 | ok |
| object put (daemon) | 349 | 3 | ok |
| object get (daemon) | 372 | 3 | ok |
| object head (daemon) | 356 | 3 | ok |
| object list (daemon) | 359 | 3 | ok |
| object delete | 539 | 1 | ok |
| backup | 643 | 1 | ok |
| backup restore | 589 | 1 | ok |
| cell delete | 564 | 1 | ok |
| cell gc (daemon) | 309 | 3 | ok |
| cell list (fast.sh) | 123 | 3 | ok |
| version (fast.sh) | 122 | 3 | ok |
| docker | - | 0 | skip: daemon not available |
| seaweedfs s3 root | - | 0 | skip: not reachable on :8333 |
