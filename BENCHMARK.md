# Nestd benchmark

Date 2026-12-22 17:42 local, OTP 27, schedulers 8, single node, local file store (/tmp), no bucket/fleet. Each metric: 3 runs, median reported, runs in parentheses.

| Feature | celld published | Nestd measured (median) | workload | verdict |
|---|---|---|---|---|
| Warm cell request p50 (1000 sends, resident) | 1.1 ms | 0.293 ms (runs 0.303/0.293/0.280) | similar: resident request, local store vs zero bucket ops | faster |
| Warm cell request p99 | 7 ms | 0.582 ms (runs 1.142/0.522/0.582) | similar | faster |
| Cold activation p50 (shed, then get_state, 100 cells) | not published | 0.362 ms (runs 0.385/0.323/0.362) | not-comparable: local state file vs bucket restore | not-comparable |
| Cell spawn (first send, fresh cell, 300/run) | not published | 1503 spawns/s (runs 1833/1314/1503) | not-comparable | not-comparable |
| Resident density (1000 resident cells) | 1000 resident / 8 GB node | 1000 cells, 33.4 MB proc mem, 34982 B/cell (runs 34982/34982/34982) | not-comparable: BEAM process mem only, no VM/SQLite page cache | not-comparable |
| Hibernated memory (100k hibernated procs) | inactive ~zero (bucket bytes) | 792 B/proc (runs 792/792/792) | not-comparable: hibernated BEAM proc vs evicted isolate | not-comparable |
| Durable local ack p50 (store put, no fsync) | bucket ack ~600 ms, fleet ~25 ms | 0.154 ms (runs 0.156/0.154/0.141) | not-comparable: local fsync-less file ack, not bucket proof | not-comparable |
| CAS claimants 50 (1 cell, distinct nodes) | 500 claimants, zero violations | winners/run 1/1/1, 13.2 ms median (runs 10.4/13.2/16.1 ms), 0 timeouts/exits | similar, smaller N, local store CAS | not-comparable: no published time |
| CAS claimants 500 (1 cell, distinct nodes) | 500 claimants, zero violations | winners/run 1/1/1, 29.3 ms median (runs 29.3/85.2/25.2 ms), 0 timeouts/exits | same N, local store CAS vs bucket CAS | not-comparable: no published time |
| Queue single push+pull+ack (append-log, write-acked, no fsync) | not published | 15837 items/s (runs 15837/15748/16061) | not-comparable | not-comparable |
| Queue batch push_batch+pull_batch+ack_batch (100/batch) | not published | 355593 items/s (runs 355593/348979/370755) | not-comparable | not-comparable |
| Queue single, queue_sync=true (fsync per op) | not published | 12925 items/s (runs 12814/13088/12925) | not-comparable: power-loss durable mode | not-comparable |
| KV single put+get (file per key) | not published | 4872 put+get/s (runs 4872/4886/4627) | not-comparable | not-comparable |
| KV fast put+get (ETS write-back, async, flush excluded) | not published | 326488 put+get/s (runs 310174/326488/328872) | not-comparable: not durable until flush | not-comparable |
| KV fast put+get+flush (2000 keys, flush included) | not published | 6157 put+get/s (runs 6157/6392/5798) | not-comparable: durable at KV file level after flush | not-comparable |
| SQL insert+select (generic table API, 200/run) | not published | 2435 insert+select/s (runs 2504/2282/2435) | not-comparable | not-comparable |
| WS echo roundtrip (1 conn, masked frames, state JSON reply) | not published | 1974 echo/s (runs 1974/1962/2047) | not-comparable | not-comparable |
| Snapshot pack (4 MiB, zlib+sha256 chunks) | not published | 205.7 MB/s (runs 180.7/251.1/205.7) | not-comparable | not-comparable |
| Snapshot unpack (4 MiB, verified) | not published | 359.7 MB/s (runs 359.7/323.9/424.5) | not-comparable | not-comparable |
| LTX encode (512 pages x 4 KiB, zlib+sha256) | not published | 18770 pages/s (runs 16855/18770/22408) | not-comparable | not-comparable |
| LTX decode (512 pages x 4 KiB, verified) | not published | 41310 pages/s (runs 34534/41310/43851) | not-comparable | not-comparable |
| S3 SigV4 sign (local signing only, no HTTP) | not published | 13717 sign/s (runs 12374/13717/13884) | not-comparable | not-comparable |
| Docker backend start/exec | not published | real alpine start 299 ms via compat socket; verify-docker.sh | not-comparable | real |
| Fleet (multi-node cells + WS, node loss) | 10 nodes, 10k cells, 20k WS, 11 s tail after 2-node loss | not measured here (single node, no bucket) | not-comparable | not-comparable |

## Before/after optimisation (queue + KV)

Before: single-run numbers from the previous BENCHMARK.md on this host class (queue 771-1172 items/s across v0.2.1/v0.3.0, KV 2645-3443 put+get/s). After: median of 3 above. Host is noisy; treat ratios as approximate.

| Path | before | after (median) | change | durability |
|---|---|---|---|---|
| Queue single push+pull+ack | 771-1172 items/s | 15837 items/s | 13.5-20.5x | write-acked append log, no fsync (same level as old rename, no fsync) |
| Queue batch (100/batch) | n/a (no batch push/ack) | 355593 items/s | new | one log write per batch op |
| KV single put+get | 2645-3443/s | 4872/s | unchanged path (nestd_kv untouched) | file per key, no fsync |
| KV fast put+get | n/a | 326488/s | new | ASYNC ETS write-back, durable only after flush/0 |
| KV fast put+get+flush | n/a | 6157/s | new | flush persists via nestd_kv |

Notes: queue_sync=true row is the power-loss durable queue mode (fsync per mutation); fsync is near-free on this host's /tmp, so that row does not predict fsync cost on real disk. Bench classes source). KV fast async numbers must not be quoted as durable throughput; the flush-included row is the durable comparison. CAS winners must be exactly 1 per run; any other count is a correctness violation, not a speed result.

Bench wall time: 18.1 s. Store dir and resident cells cleaned up on exit.
=SUPERVISOR REPORT==== 22-Dec-2026::17:42:19.812210 ===
    supervisor: {local,nestd_sup}
    errorContext: child_terminated
    reason: normal
    offender: [{pid,<0.128.0>},
               {id,nestd_kv_fast},
               {mfargs,{nestd_kv_fast,start_link,[]}},
               {restart_type,permanent},
               {significant,false},
               {shutdown,5000},
               {child_type,worker}]

