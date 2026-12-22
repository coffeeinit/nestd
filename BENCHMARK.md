# Nestd benchmark

Date 2026-12-22 16:2 local, OTP 26, schedulers 4, single node, local file store (/tmp), no bucket/fleet. Each metric: 3 runs, median reported, runs in parentheses.

| Feature | celld published | Nestd measured (median) | workload | verdict |
|---|---|---|---|---|
| Warm cell request p50 (1000 sends, resident) | 1.1 ms | 0.976 ms (runs 0.946/1.004/0.976) | not-comparable: resident request, local fsync store vs celld bucket/isolate | not-comparable |
| Warm cell request p99 | 7 ms | 22.930 ms (runs 22.574/22.930/29.759) | similar | not-comparable |
| Cold activation p50 (shed, then get_state, 100 cells) | not published | 0.741 ms (runs 1.772/0.685/0.741) | not-comparable: local state file vs bucket restore | not-comparable |
| Cell spawn (first send, fresh cell, 300/run) | not published | 331 spawns/s (runs 380/331/274) | not-comparable | not-comparable |
| Resident density (1000 resident cells) | 1000 resident / 8 GB node | 1000 cells, 30.2 MB proc mem, 31693 B/cell (runs 28652/31693/42922) | not-comparable: BEAM process mem only, no VM/SQLite page cache | not-comparable |
| Hibernated memory (100k hibernated procs) | inactive ~zero (bucket bytes) | 808 B/proc (runs 808/808/808) | not-comparable: hibernated BEAM proc vs evicted isolate | not-comparable |
| Durable local ack p50 (store put, fsync tmp+dir) | bucket ack ~600 ms, fleet ~25 ms | 0.181 ms (runs 0.169/0.206/0.181) | not-comparable: local fsync file ack, not bucket proof | not-comparable |
| CAS claimants 50 (1 cell, distinct nodes) | 500 claimants, zero violations | winners/run 1/1/1, 45.3 ms median (runs 45.3/47.8/35.9 ms), 0 timeouts/exits | similar, smaller N, local store CAS | not-comparable: no published time |
| CAS claimants 500 (1 cell, distinct nodes) | 500 claimants, zero violations | winners/run 1/1/1, 453.7 ms median (runs 453.7/417.7/482.9 ms), 0 timeouts/exits | same N, local store CAS vs bucket CAS | not-comparable: no published time |
| Queue single push+pull+ack (append-log, write-acked, no fsync) | not published | 8327 items/s (runs 9859/8327/8036) | not-comparable | not-comparable |
| Queue batch push_batch+pull_batch+ack_batch (100/batch) | not published | 90925 items/s (runs 56961/95201/90925) | not-comparable | not-comparable |
| Queue single, queue_sync=true (fsync per op) | not published | 3599 items/s (runs 3484/3599/15319) | not-comparable: power-loss durable mode | not-comparable |
| KV single put+get (file per key) | not published | 1690 put+get/s (runs 1427/2170/1690) | not-comparable | not-comparable |
| KV fast put+get (ETS write-back, async, flush excluded) | not published | 215747 put+get/s (runs 215747/212535/232889) | not-comparable: not durable until flush | not-comparable |
| KV fast put+get+flush (2000 keys, flush included) | not published | 1814 put+get/s (runs 1814/1665/2261) | not-comparable: durable at KV file level after flush | not-comparable |
| SQL insert+select (generic table API, 200/run) | not published | 1853 insert+select/s (runs 1682/2014/1853) | not-comparable | not-comparable |
| SQL insert_batch+select (500 rows/batch, v1.2.1) | not published | 833333 rows/s (runs 840336/794913/833333) | not-comparable | not-comparable |
| Output gate group commit (100 replies, 5ms proof, v1.2.1) | bucket ack ~600 ms, fleet ~25 ms | 1 proofs/100 replies, 6.1 ms wall (runs 6/6/6) | proof coalesced per cell+epoch; local proof fun, not bucket | not-comparable |
| WS echo roundtrip (1 conn, masked frames, state JSON reply) | not published | 468 echo/s (runs 486/468/328) | not-comparable | not-comparable |
| Snapshot pack (4 MiB, zlib+sha256 chunks) | not published | 217.9 MB/s (runs 61.6/217.9/360.0) | not-comparable | not-comparable |
| Snapshot unpack (4 MiB, verified) | not published | 466.7 MB/s (runs 187.2/466.7/613.8) | not-comparable | not-comparable |
| LTX encode (512 pages x 4 KiB, zlib+sha256) | not published | 24724 pages/s (runs 24724/8407/33907) | not-comparable | not-comparable |
| LTX decode (512 pages x 4 KiB, verified) | not published | 57136 pages/s (runs 58554/53361/57136) | not-comparable | not-comparable |
| S3 SigV4 sign (local signing only, no HTTP) | not published | 19164 sign/s (runs 12715/19164/20427) | not-comparable | not-comparable |
| Docker backend start/exec | not published | not-measured in this run (see verify-docker.sh) | not-comparable | not-measured |
| Fleet (multi-node cells + WS, node loss) | 10 nodes, 10k cells, 20k WS, 11 s tail after 2-node loss | not-measured in this run (scripts/fleet-soak.sh, see SOAK.md) | not-comparable | not-comparable |

## Before/after optimisation (queue + KV)

Before: single-run numbers from the previous BENCHMARK.md on this host class (queue 771-1172 items/s across v0.2.1/v0.3.0, KV 2645-3443 put+get/s). After: median of 3 above. Host is noisy; treat ratios as approximate.

| Path | before | after (median) | change | durability |
|---|---|---|---|---|
| Queue single push+pull+ack | 771-1172 items/s | 8327 items/s | 7.1-10.8x | write-acked append log, no fsync (same level as old rename, no fsync) |
| Queue batch (100/batch) | n/a (no batch push/ack) | 90925 items/s | new | one log write per batch op |
| KV single put+get | 2645-3443/s | 1690/s | unchanged path (nestd_kv untouched) | file per key, no fsync |
| KV fast put+get | n/a | 215747/s | new | ASYNC ETS write-back, durable only after flush/0 |
| KV fast put+get+flush | n/a | 1814/s | new | flush persists via nestd_kv |

Notes: queue_sync=true row is the power-loss durable queue mode (fsync per mutation); fsync is near-free on this host's /tmp, so that row does not predict fsync cost on real disk. Bench classes source). KV fast async numbers must not be quoted as durable throughput; the flush-included row is the durable comparison. CAS winners must be exactly 1 per run; any other count is a correctness violation, not a speed result.

Bench wall time: 325.4 s. Store dir and resident cells cleaned up on exit.
=SUPERVISOR REPORT==== 22-Dec-2026::16:07:46.824800 ===
    supervisor: {local,nestd_sup}
    errorContext: child_terminated
    reason: normal
    offender: [{pid,<0.137.0>},
               {id,nestd_kv_fast},
               {mfargs,{nestd_kv_fast,start_link,[]}},
               {restart_type,permanent},
               {significant,false},
               {shutdown,5000},
               {child_type,worker}]

