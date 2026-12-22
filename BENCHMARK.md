# Nestd benchmark

Date 2026-12-22 12:6 local, OTP 25, schedulers 4, single node, local file store (/tmp), no bucket/fleet. Each metric: 3 runs, median reported, runs in parentheses.

| Feature | celld published | Nestd measured (median) | workload | verdict |
|---|---|---|---|---|
| Warm cell request p50 (1000 sends, resident) | 1.1 ms | 0.162 ms (runs 0.161/0.162/0.283) | similar: resident request, local store vs zero bucket ops | faster |
| Warm cell request p99 | 7 ms | 0.952 ms (runs 1.044/0.952/0.881) | similar | faster |
| Cold activation p50 (shed, then get_state, 100 cells) | not published | 0.247 ms (runs 0.315/0.201/0.247) | not-comparable: local state file vs bucket restore | not-comparable |
| Cell spawn (first send, fresh cell, 300/run) | not published | 2106 spawns/s (runs 2262/2106/1566) | not-comparable | not-comparable |
| Resident density (1000 resident cells) | 1000 resident / 8 GB node | 1000 cells, 51.1 MB proc mem, 53579 B/cell (runs 53617/53579/53579) | not-comparable: BEAM process mem only, no VM/SQLite page cache | not-comparable |
| Hibernated memory (100k hibernated procs) | inactive ~zero (bucket bytes) | 808 B/proc (runs 808/808/808) | not-comparable: hibernated BEAM proc vs evicted isolate | not-comparable |
| Durable local ack p50 (store put, no fsync) | bucket ack ~600 ms, fleet ~25 ms | 0.081 ms (runs 0.144/0.081/0.080) | not-comparable: local fsync-less file ack, not bucket proof | not-comparable |
| CAS claimants 50 (1 cell, distinct nodes) | 500 claimants, zero violations | winners/run 1/1/1, 10.8 ms median (runs 10.8/37.8/9.3 ms), 0 timeouts/exits | similar, smaller N, local store CAS | not-comparable: no published time |
| CAS claimants 500 (1 cell, distinct nodes) | 500 claimants, zero violations | winners/run 1/1/1, 130.8 ms median (runs 193.2/130.8/79.4 ms), 0 timeouts/exits | same N, local store CAS vs bucket CAS | not-comparable: no published time |
| Queue single push+pull+ack (append-log, write-acked, no fsync) | not published | 17396 items/s (runs 16138/17396/19603) | not-comparable | not-comparable |
| Queue batch push_batch+pull_batch+ack_batch (100/batch) | not published | 588062 items/s (runs 201450/588062/784929) | not-comparable | not-comparable |
| Queue single, queue_sync=true (fsync per op) | not published | 25871 items/s (runs 25927/25871/7505) | not-comparable: power-loss durable mode | not-comparable |
| KV single put+get (file per key) | not published | 5022 put+get/s (runs 5022/4750/6039) | not-comparable | not-comparable |
| KV fast put+get (ETS write-back, async, flush excluded) | not published | 373629 put+get/s (runs 216617/373629/388063) | not-comparable: not durable until flush | not-comparable |
| KV fast put+get+flush (2000 keys, flush included) | not published | 5326 put+get/s (runs 4536/6714/5326) | not-comparable: durable at KV file level after flush | not-comparable |
| SQL insert+select (generic table API, 200/run) | not published | 2568 insert+select/s (runs 3704/2393/2568) | not-comparable | not-comparable |
| WS echo roundtrip (1 conn, masked frames, state JSON reply) | not published | 2198 echo/s (runs 2194/2322/2198) | not-comparable | not-comparable |
| Snapshot pack (4 MiB, zlib+sha256 chunks) | not published | 276.8 MB/s (runs 276.8/244.5/416.0) | not-comparable | not-comparable |
| Snapshot unpack (4 MiB, verified) | not published | 140.9 MB/s (runs 92.6/245.2/140.9) | not-comparable | not-comparable |
| LTX encode (512 pages x 4 KiB, zlib+sha256) | not published | 37586 pages/s (runs 23319/37586/38566) | not-comparable | not-comparable |
| LTX decode (512 pages x 4 KiB, verified) | not published | 53878 pages/s (runs 42504/54026/53878) | not-comparable | not-comparable |
| S3 SigV4 sign (local signing only, no HTTP) | not published | 23236 sign/s (runs 12425/25869/23236) | not-comparable | not-comparable |
| Docker backend start/exec | not published | real alpine start 299 ms via compat socket; verify-docker.sh | not-comparable | real |
| Fleet (multi-node cells + WS, node loss) | 10 nodes, 10k cells, 20k WS, 11 s tail after 2-node loss | not measured here (single node, no bucket) | not-comparable | not-comparable |

## Before/after optimisation (queue + KV)

Before: single-run numbers from the previous BENCHMARK.md on this host class (queue 771-1172 items/s across v0.2.1/v0.3.0, KV 2645-3443 put+get/s). After: median of 3 above. Host is noisy; treat ratios as approximate.

| Path | before | after (median) | change | durability |
|---|---|---|---|---|
| Queue single push+pull+ack | 771-1172 items/s | 17396 items/s | 14.8-22.6x | write-acked append log, no fsync (same level as old rename, no fsync) |
| Queue batch (100/batch) | n/a (no batch push/ack) | 588062 items/s | new | one log write per batch op |
| KV single put+get | 2645-3443/s | 5022/s | unchanged path (nestd_kv untouched) | file per key, no fsync |
| KV fast put+get | n/a | 373629/s | new | ASYNC ETS write-back, durable only after flush/0 |
| KV fast put+get+flush | n/a | 5326/s | new | flush persists via nestd_kv |

Notes: queue_sync=true row is the power-loss durable queue mode (fsync per mutation); fsync is near-free on this host's /tmp, so that row does not predict fsync cost on real disk. Bench classes source). KV fast async numbers must not be quoted as durable throughput; the flush-included row is the durable comparison. CAS winners must be exactly 1 per run; any other count is a correctness violation, not a speed result.

Bench wall time: 16.2 s. Store dir and resident cells cleaned up on exit.
=SUPERVISOR REPORT==== 22-Dec-2026::12:06:32.241842 ===
    supervisor: {local,nestd_sup}
    errorContext: child_terminated
    reason: normal
    offender: [{pid,<0.130.0>},
               {id,nestd_kv_fast},
               {mfargs,{nestd_kv_fast,start_link,[]}},
               {restart_type,permanent},
               {significant,false},
               {shutdown,5000},
               {child_type,worker}]

