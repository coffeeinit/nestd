# Nestd per-command benchmark

Host: Linux 7.0.0-58-generic x86_64, OTP 26, date 2026-12-22T16:08:37Z.
Daemon cmds run via operator API (VM boot only, no app
start); standalone cmds start their own app. HTTP timings
are against the running daemon. Core table: BENCHMARK.md.

| command | median ms | runs | status |
|---|---:|---:|---|
| help | 309 | 3 | ok |
| version | 283 | 3 | ok |
| diagnose (daemon) | 320 | 3 | ok |
| alarms (daemon) | 395 | 3 | ok |
| http health | 10 | 3 | ok |
| http metrics | 10 | 3 | rc=22 |
| http cell message | 11 | 3 | ok |
| http cell state | 9 | 3 | ok |
| cell send | 375 | 3 | ok |
| cell list | 374 | 3 | ok |
| cell inspect | 355 | 3 | ok |
| logs (daemon) | 383 | 3 | ok |
| deploy <dir> gen1 | 636 | 1 | ok |
| deploy <dir> gen2 | 648 | 1 | ok |
| deploy current (daemon) | 386 | 3 | ok |
| deploy list (daemon) | 385 | 3 | ok |
| deploy rollback | 620 | 1 | ok |
| deploy prune | 532 | 1 | ok |
| kv put (daemon) | 418 | 3 | ok |
| kv get (daemon) | 376 | 3 | ok |
| kv list (daemon) | 388 | 3 | ok |
| kv delete | 366 | 1 | ok |
| queue push (daemon) | 392 | 3 | ok |
| queue pull (daemon) | 375 | 3 | ok |
| queue ack | 792 | 1 | rc=1 |
| queue nack | 1434 | 1 | ok |
| queue dlq (daemon) | 389 | 3 | ok |
| sql create-table | 563 | 1 | ok |
| sql insert (daemon) | 395 | 3 | ok |
| sql select (daemon) | 360 | 3 | ok |
| sql tables (daemon) | 394 | 3 | ok |
| object put (daemon) | 441 | 3 | ok |
| object get (daemon) | 460 | 3 | ok |
| object head (daemon) | 428 | 3 | ok |
| object list (daemon) | 416 | 3 | ok |
| object delete | 576 | 1 | ok |
| backup | 624 | 1 | ok |
| backup restore | 619 | 1 | ok |
| cell delete | 576 | 1 | ok |
| cell gc (daemon) | 371 | 3 | ok |
| cell list (fast.sh) | 126 | 3 | ok |
| version (fast.sh) | 126 | 3 | ok |
| docker | - | 0 | skip: daemon not available |
| seaweedfs s3 root | - | 0 | skip: not reachable on :8333 |
