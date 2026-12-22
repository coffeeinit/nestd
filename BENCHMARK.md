# Nestd benchmark

Date 2026-12-22 14:36 local, OTP 25, schedulers 4, single node, local file store (/tmp), no bucket/fleet. Each metric: 3 runs, median reported, runs in parentheses.

| Feature | celld published | Nestd measured (median) | workload | verdict |
|---|---|---|---|---|
| Warm cell request p50 (1000 sends, resident) | 1.1 ms | 0.805 ms (runs 0.805/0.824/0.797) | not-comparable: resident request, local fsync store vs celld bucket/isolate | not-comparable |
| Warm cell request p99 | 7 ms | 19.733 ms (runs 20.380/11.477/19.733) | similar | not-comparable |
| Cold activation p50 (shed, then get_state, 100 cells) | not published | 0.974 ms (runs 0.944/0.974/2.097) | not-comparable: local state file vs bucket restore | not-comparable |
| Cell spawn (first send, fresh cell, 300/run) | not published | 355 spawns/s (runs 346/356/355) | not-comparable | not-comparable |
| Resident density (1000 resident cells) | 1000 resident / 8 GB node | 1000 cells, 33.2 MB proc mem, 34803 B/cell (runs 34442/34803/36360) | not-comparable: BEAM process mem only, no VM/SQLite page cache | not-comparable |
| Hibernated memory (100k hibernated procs) | inactive ~zero (bucket bytes) | 808 B/proc (runs 808/808/808) | not-comparable: hibernated BEAM proc vs evicted isolate | not-comparable |
| Durable local ack p50 (store put, fsync tmp+dir) | bucket ack ~600 ms, fleet ~25 ms | 0.130 ms (runs 0.130/0.130/0.130) | not-comparable: local fsync file ack, not bucket proof | not-comparable |
| CAS claimants 50 (1 cell, distinct nodes) | 500 claimants, zero violations | winners/run 1/1/1, 20.3 ms median (runs 17.7/66.2/20.3 ms), 0 timeouts/exits | similar, smaller N, local store CAS | not-comparable: no published time |
| CAS claimants 500 (1 cell, distinct nodes) | 500 claimants, zero violations | winners/run 1/1/1, 445.9 ms median (runs 374.8/445.9/586.5 ms), 0 timeouts/exits | same N, local store CAS vs bucket CAS | not-comparable: no published time |
| Queue single push+pull+ack (append-log, write-acked, no fsync) | not published | 8449 items/s (runs 6429/8449/12207) | not-comparable | not-comparable |
| Queue batch push_batch+pull_batch+ack_batch (100/batch) | not published | 116505 items/s (runs 100454/116505/181245) | not-comparable | not-comparable |
| Queue single, queue_sync=true (fsync per op) | not published | 20538 items/s (runs 7100/20538/22415) | not-comparable: power-loss durable mode | not-comparable |
| KV single put+get (file per key) | not published | 2145 put+get/s (runs 2145/965/2426) | not-comparable | not-comparable |
| KV fast put+get (ETS write-back, async, flush excluded) | not published | 325675 put+get/s (runs 294074/369010/325675) | not-comparable: not durable until flush | not-comparable |
| KV fast put+get+flush (2000 keys, flush included) | not published | 2180 put+get/s (runs 997/2302/2180) | not-comparable: durable at KV file level after flush | not-comparable |
| SQL insert+select (generic table API, 200/run) | not published | 1519 insert+select/s (runs 1519/1055/1852) | not-comparable | not-comparable |
| SQL insert_batch+select (500 rows/batch, v1.2.1) | not published | 934579 rows/s (runs 927644/934579/968992) | not-comparable | not-comparable |
| Output gate group commit (100 replies, 5ms proof, v1.2.1) | bucket ack ~600 ms, fleet ~25 ms | 1 proofs/100 replies, 6.2 ms wall (runs 6/6/6) | proof coalesced per cell+epoch; local proof fun, not bucket | not-comparable |
| WS echo roundtrip (1 conn, masked frames, state JSON reply) | not published | 444 echo/s (runs 308/748/444) | not-comparable | not-comparable |
| Snapshot pack (4 MiB, zlib+sha256 chunks) | not published | 287.5 MB/s (runs 60.3/287.5/356.1) | not-comparable | not-comparable |
| Snapshot unpack (4 MiB, verified) | not published | 423.4 MB/s (runs 423.4/743.8/403.6) | not-comparable | not-comparable |
| LTX encode (512 pages x 4 KiB, zlib+sha256) | not published | 25783 pages/s (runs 14599/29886/25783) | not-comparable | not-comparable |
| LTX decode (512 pages x 4 KiB, verified) | not published | 46643 pages/s (runs 49297/46643/45382) | not-comparable | not-comparable |
| S3 SigV4 sign (local signing only, no HTTP) | not published | 11144 sign/s (runs 9546/11144/12226) | not-comparable | not-comparable |
| Docker backend start/exec | not published | not-measured in this run (see verify-docker.sh) | not-comparable | not-measured |
| Fleet (multi-node cells + WS, node loss) | 10 nodes, 10k cells, 20k WS, 11 s tail after 2-node loss | not-measured in this run (scripts/fleet-soak.sh, see SOAK.md) | not-comparable | not-comparable |

## Before/after optimisation (queue + KV)

Before: single-run numbers from the previous BENCHMARK.md on this host class (queue 771-1172 items/s across v0.2.1/v0.3.0, KV 2645-3443 put+get/s). After: median of 3 above. Host is noisy; treat ratios as approximate.

| Path | before | after (median) | change | durability |
|---|---|---|---|---|
| Queue single push+pull+ack | 771-1172 items/s | 8449 items/s | 7.2-11.0x | write-acked append log, no fsync (same level as old rename, no fsync) |
| Queue batch (100/batch) | n/a (no batch push/ack) | 116505 items/s | new | one log write per batch op |
| KV single put+get | 2645-3443/s | 2145/s | unchanged path (nestd_kv untouched) | file per key, no fsync |
| KV fast put+get | n/a | 325675/s | new | ASYNC ETS write-back, durable only after flush/0 |
| KV fast put+get+flush | n/a | 2180/s | new | flush persists via nestd_kv |

Notes: queue_sync=true row is the power-loss durable queue mode (fsync per mutation); fsync is near-free on this host's /tmp, so that row does not predict fsync cost on real disk. Bench classes source). KV fast async numbers must not be quoted as durable throughput; the flush-included row is the durable comparison. CAS winners must be exactly 1 per run; any other count is a correctness violation, not a speed result.

Bench wall time: 87.9 s. Store dir and resident cells cleaned up on exit.
=SUPERVISOR REPORT==== 22-Dec-2026::14:37:55.886382 ===
    supervisor: {local,nestd_sup}
    errorContext: child_terminated
    reason: normal
    offender: [{pid,<0.132.0>},
               {id,nestd_kv_fast},
               {mfargs,{nestd_kv_fast,start_link,[]}},
               {restart_type,permanent},
               {significant,false},
               {shutdown,5000},
               {child_type,worker}]

