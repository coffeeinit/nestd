# Nestd per-command benchmark

Host: Linux 7.0.0-48-generic x86_64, OTP 27, date 2026-12-22T16:16:39Z.
Daemon cmds run via operator API (VM boot only, no app
start); standalone cmds start their own app. HTTP timings
are against the running daemon. Core table: BENCHMARK.md.

| command | median ms | runs | status |
|---|---:|---:|---|
| help | 360 | 3 | ok |
| version | 376 | 3 | ok |
| diagnose (daemon) | 463 | 3 | ok |
| alarms (daemon) | 490 | 3 | ok |
| http health | 18 | 3 | ok |
| http metrics | 19 | 3 | rc=22 |
| http cell message | 35 | 3 | ok |
| http cell state | 27 | 3 | ok |
| cell send | 500 | 3 | ok |
| cell list | 490 | 3 | ok |
| cell inspect | 443 | 3 | ok |
| logs (daemon) | 460 | 3 | ok |
| deploy <dir> gen1 | 702 | 1 | ok |
| deploy <dir> gen2 | 691 | 1 | ok |
| deploy current (daemon) | 450 | 3 | ok |
| deploy list (daemon) | 517 | 3 | ok |
| deploy rollback | 744 | 1 | ok |
| deploy prune | 659 | 1 | ok |
| kv put (daemon) | 455 | 3 | ok |
| kv get (daemon) | 445 | 3 | ok |
| kv list (daemon) | 462 | 3 | ok |
| kv delete | 444 | 1 | ok |
| queue push (daemon) | 440 | 3 | ok |
| queue pull (daemon) | 463 | 3 | ok |
| queue ack | 776 | 1 | rc=1 |
| queue nack | 1053 | 1 | ok |
| queue dlq (daemon) | 438 | 3 | ok |
| sql create-table | 694 | 1 | ok |
| sql insert (daemon) | 479 | 3 | ok |
| sql select (daemon) | 452 | 3 | ok |
| sql tables (daemon) | 448 | 3 | ok |
| object put (daemon) | 451 | 3 | ok |
| object get (daemon) | 436 | 3 | ok |
| object head (daemon) | 443 | 3 | ok |
| object list (daemon) | 442 | 3 | ok |
| object delete | 666 | 1 | ok |
| backup | 712 | 1 | ok |
| backup restore | 720 | 1 | ok |
| cell delete | 650 | 1 | ok |
| cell gc (daemon) | 441 | 3 | ok |
| cell list (fast.sh) | 150 | 3 | ok |
| version (fast.sh) | 148 | 3 | ok |
| docker info | 83 | 3 | ok |
| docker run alpine echo | 577 | 3 | ok |
| seaweedfs s3 root | 19 | 3 | ok |
