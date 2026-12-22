# Nestd per-command benchmark

Host: Linux 7.0.0-58-generic x86_64, OTP 25, date 2026-12-22T14:38:38Z.
Daemon cmds run via operator API (VM boot only, no app
start); standalone cmds start their own app. HTTP timings
are against the running daemon. Core table: BENCHMARK.md.

| command | median ms | runs | status |
|---|---:|---:|---|
| help | 219 | 3 | ok |
| version | 212 | 3 | ok |
| diagnose (daemon) | 292 | 3 | ok |
| alarms (daemon) | 315 | 3 | ok |
| http health | 9 | 3 | ok |
| http metrics | 10 | 3 | rc=22 |
| http cell message | 11 | 3 | ok |
| http cell state | 9 | 3 | ok |
| cell send | 318 | 3 | ok |
| cell list | 314 | 3 | ok |
| cell inspect | 322 | 3 | ok |
| logs (daemon) | 328 | 3 | ok |
| deploy <dir> gen1 | 826 | 1 | ok |
| deploy <dir> gen2 | 594 | 1 | ok |
| deploy current (daemon) | 317 | 3 | ok |
| deploy list (daemon) | 306 | 3 | ok |
| deploy rollback | 574 | 1 | ok |
| deploy prune | 503 | 1 | ok |
| kv put (daemon) | 338 | 3 | ok |
| kv get (daemon) | 319 | 3 | ok |
| kv list (daemon) | 336 | 3 | ok |
| kv delete | 339 | 1 | ok |
| queue push (daemon) | 335 | 3 | ok |
| queue pull (daemon) | 336 | 3 | ok |
| queue ack | 655 | 1 | rc=1 |
| queue nack | 1079 | 1 | ok |
| queue dlq (daemon) | 347 | 3 | ok |
| sql create-table | 483 | 1 | ok |
| sql insert (daemon) | 321 | 3 | ok |
| sql select (daemon) | 317 | 3 | ok |
| sql tables (daemon) | 328 | 3 | ok |
| object put (daemon) | 324 | 3 | ok |
| object get (daemon) | 385 | 3 | ok |
| object head (daemon) | 328 | 3 | ok |
| object list (daemon) | 327 | 3 | ok |
| object delete | 508 | 1 | ok |
| backup | 648 | 1 | ok |
| backup restore | 531 | 1 | ok |
| cell delete | 530 | 1 | ok |
| cell gc (daemon) | 379 | 3 | ok |
| cell list (fast.sh) | 136 | 3 | ok |
| version (fast.sh) | 132 | 3 | ok |
| docker | - | 0 | skip: daemon not available |
| seaweedfs s3 root | - | 0 | skip: not reachable on :8333 |
