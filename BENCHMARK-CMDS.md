# Nestd per-command benchmark

Host: Linux 7.0.0-58-generic x86_64, OTP 25, date 2026-12-22T11:21:00Z.
CLI timings include Erlang VM + app startup per invocation
(each standalone cmd starts its own app); HTTP timings are
against the running daemon. Core table: BENCHMARK.md.

| command | median ms | runs | status |
|---|---:|---:|---|
| help | 540 | 3 | ok |
| version | 227 | 3 | ok |
| diagnose | 297 | 3 | ok |
| alarms | 504 | 3 | ok |
| http health | 10 | 3 | ok |
| http metrics | 10 | 3 | ok |
| http cell message | 11 | 3 | ok |
| http cell state | 10 | 3 | ok |
| cell send | 397 | 3 | ok |
| cell list | 378 | 3 | ok |
| cell inspect | 343 | 3 | ok |
| logs | 485 | 3 | ok |
| deploy <dir> gen1 | 576 | 1 | ok |
| deploy <dir> gen2 | 565 | 1 | ok |
| deploy current | 491 | 3 | ok |
| deploy list | 494 | 3 | ok |
| deploy rollback | 493 | 1 | ok |
| deploy prune | 505 | 1 | ok |
| kv put | 500 | 3 | ok |
| kv get | 488 | 3 | ok |
| kv list | 501 | 3 | ok |
| kv delete | 511 | 1 | ok |
| queue push | 495 | 3 | ok |
| queue pull | 485 | 3 | ok |
| queue ack | 432 | 1 | ok |
| queue nack | 586 | 1 | ok |
| queue dlq | 516 | 3 | ok |
| sql create-table | 491 | 1 | ok |
| sql insert | 503 | 3 | ok |
| sql select | 523 | 3 | ok |
| sql tables | 564 | 3 | ok |
| object put | 575 | 3 | ok |
| object get | 500 | 3 | ok |
| object head | 502 | 3 | ok |
| object list | 510 | 3 | ok |
| object delete | 483 | 1 | ok |
| backup | 991 | 1 | ok |
| backup restore | 618 | 1 | ok |
| cell delete | 504 | 1 | ok |
| cell gc --dry-run | 497 | 3 | ok |
| docker | - | 0 | skip: daemon not available |
| seaweedfs s3 root | - | 0 | skip: not reachable on :8333 (bench host) |
