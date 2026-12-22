# Nestd per-command benchmark

Host: Linux 7.0.0-48-generic x86_64, OTP 27, date 2026-12-22T12:13:10Z.
Daemon cmds run via operator API (VM boot only, no app
start); standalone cmds start their own app. HTTP timings
are against the running daemon. Core table: BENCHMARK.md.

| command | median ms | runs | status |
|---|---:|---:|---|
| help | 363 | 3 | ok |
| version | 353 | 3 | ok |
| diagnose (daemon) | 407 | 3 | ok |
| alarms (daemon) | 363 | 3 | ok |
| http health | 19 | 3 | ok |
| http metrics | 18 | 3 | ok |
| http cell message | 18 | 3 | ok |
| http cell state | 17 | 3 | ok |
| cell send | 329 | 3 | ok |
| cell list | 342 | 3 | ok |
| cell inspect | 347 | 3 | ok |
| logs (daemon) | 356 | 3 | ok |
| deploy <dir> gen1 | 122 | 1 | ok |
| deploy <dir> gen2 | 711 | 1 | ok |
| deploy current (daemon) | 445 | 3 | ok |
| deploy list (daemon) | 393 | 3 | ok |
| deploy rollback | 638 | 1 | ok |
| deploy prune | 587 | 1 | ok |
| kv put (daemon) | 370 | 3 | ok |
| kv get (daemon) | 400 | 3 | ok |
| kv list (daemon) | 344 | 3 | ok |
| kv delete | 700 | 1 | ok |
| queue push (daemon) | 377 | 3 | ok |
| queue pull (daemon) | 387 | 3 | ok |
| queue ack | 734 | 1 | ok |
| queue nack | 712 | 1 | ok |
| queue dlq (daemon) | 367 | 3 | ok |
| sql create-table | 1462 | 1 | ok |
| sql insert (daemon) | 393 | 3 | ok |
| sql select (daemon) | 382 | 3 | ok |
| sql tables (daemon) | 379 | 3 | ok |
| object put (daemon) | 375 | 3 | ok |
| object get (daemon) | 374 | 3 | ok |
| object head (daemon) | 382 | 3 | ok |
| object list (daemon) | 381 | 3 | ok |
| object delete | 1080 | 1 | ok |
| backup | 59 | 1 | ok |
| backup restore | 653 | 1 | ok |
| cell delete | 642 | 1 | ok |
| cell gc (daemon) | 380 | 3 | ok |
| cell list (fast.sh) | 120 | 3 | ok |
| version (fast.sh) | 114 | 3 | ok |
| docker info | 88 | 3 | ok |
| docker run alpine echo | 616 | 3 | ok |
| seaweedfs s3 root | 19 | 3 | ok |
