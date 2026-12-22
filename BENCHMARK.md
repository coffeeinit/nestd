# Nestd benchmark

Date 2026-12-22 21:44 local, OTP 27, schedulers 8, single node, local file store (/tmp), no bucket/fleet. Each metric: 3 runs, median reported, runs in parentheses.

| Feature | celld published | Nestd measured (median) | workload | verdict |
|---|---|---|---|---|
| Warm cell request p50 (1000 sends, resident) | 1.1 ms | 1.408 ms (runs 1.408/1.444/1.356) | not-comparable: resident request, local fsync store vs celld bucket/isolate | not-comparable |
| Warm cell request p99 | 7 ms | 3.077 ms (runs 3.371/3.077/2.477) | similar | not-comparable |
| Cold activation p50 (shed, then get_state, 100 cells) | not published | 1.361 ms (runs 1.377/1.349/1.361) | not-comparable: local state file vs bucket restore | not-comparable |
| Cell spawn (first send, fresh cell, 300/run) | not published | 308 spawns/s (runs 314/305/308) | not-comparable | not-comparable |
| Resident density (1000 resident cells) | 1000 resident / 8 GB node | 1000 cells, 33.6 MB proc mem, 35221 B/cell (runs 44348/34958/35221) | not-comparable: BEAM process mem only, no VM/SQLite page cache | not-comparable |
| Hibernated memory (100k hibernated procs) | inactive ~zero (bucket bytes) | 792 B/proc (runs 792/792/792) | not-comparable: hibernated BEAM proc vs evicted isolate | not-comparable |
| Durable local ack p50 (store put, fsync tmp+dir) | bucket ack ~600 ms, fleet ~25 ms | 0.272 ms (runs 0.268/0.272/0.275) | not-comparable: local fsync file ack, not bucket proof | not-comparable |
| CAS claimants 50 (1 cell, distinct nodes) | 500 claimants, zero violations | winners/run 1/1/1, 40.5 ms median (runs 42.8/40.5/35.1 ms), 0 timeouts/exits | similar, smaller N, local store CAS | not-comparable: no published time |
| CAS claimants 500 (1 cell, distinct nodes) | 500 claimants, zero violations | winners/run 1/1/1, 272.6 ms median (runs 277.6/272.6/263.9 ms), 0 timeouts/exits | same N, local store CAS vs bucket CAS | not-comparable: no published time |
| Queue single push+pull+ack (append-log, write-acked, no fsync) | not published | 10740 items/s (runs 11928/10740/10466) | not-comparable | not-comparable |
| Queue batch push_batch+pull_batch+ack_batch (100/batch) | not published | 87568 items/s (runs 86763/93248/87568) | not-comparable | not-comparable |
| Queue single, queue_sync=true (fsync per op) | not published | 4947 items/s (runs 4947/4803/7920) | not-comparable: power-loss durable mode | not-comparable |
| KV single put+get (file per key) | not published | 1911 put+get/s (runs 1778/1964/1911) | not-comparable | not-comparable |
| KV fast put+get (ETS write-back, async, flush excluded) | not published | 252953 put+get/s (runs 228551/252953/253373) | not-comparable: not durable until flush | not-comparable |
| KV fast put+get+flush (2000 keys, flush included) | not published | 2091 put+get/s (runs 2236/2091/2038) | not-comparable: durable at KV file level after flush | not-comparable |
| SQL insert+select (generic table API, 200/run) | not published | 1341 insert+select/s (runs 1110/1341/1863) | not-comparable | not-comparable |
| SQL insert_batch+select (500 rows/batch, v1.2.1) | not published | 534759 rows/s (runs 534759/305064/550055) | not-comparable | not-comparable |
| Output gate group commit (100 replies, 5ms proof, v1.2.1) | bucket ack ~600 ms, fleet ~25 ms | 1 proofs/100 replies, 7.3 ms wall (runs 8/7/7) | proof coalesced per cell+epoch; local proof fun, not bucket | not-comparable |
| WS echo roundtrip (1 conn, masked frames, state JSON reply) | not published | 493 echo/s (runs 493/553/480) | not-comparable | not-comparable |
| Snapshot pack (4 MiB, zlib+sha256 chunks) | not published | 225.2 MB/s (runs 171.8/225.2/251.2) | not-comparable | not-comparable |
| Snapshot unpack (4 MiB, verified) | not published | 348.2 MB/s (runs 202.4/348.2/362.4) | not-comparable | not-comparable |
| LTX encode (512 pages x 4 KiB, zlib+sha256) | not published | 10333 pages/s (runs 6268/15183/10333) | not-comparable | not-comparable |
| LTX decode (512 pages x 4 KiB, verified) | not published | 32230 pages/s (runs 30096/32697/32230) | not-comparable | not-comparable |
| S3 SigV4 sign (local signing only, no HTTP) | not published | 12062 sign/s (runs 10160/12062/12616) | not-comparable | not-comparable |
| Docker backend start/exec | not published | not-measured in this run (see verify-docker.sh) | not-comparable | not-measured |
| Fleet (multi-node cells + WS, node loss) | 10 nodes, 10k cells, 20k WS, 11 s tail after 2-node loss | not-measured in this run (scripts/fleet-soak.sh, see SOAK.md) | not-comparable | not-comparable |

## Before/after optimisation (queue + KV)

Before: single-run numbers from the previous BENCHMARK.md on this host class (queue 771-1172 items/s across v0.2.1/v0.3.0, KV 2645-3443 put+get/s). After: median of 3 above. Host is noisy; treat ratios as approximate.

| Path | before | after (median) | change | durability |
|---|---|---|---|---|
| Queue single push+pull+ack | 771-1172 items/s | 10740 items/s | 9.2-13.9x | write-acked append log, no fsync (same level as old rename, no fsync) |
| Queue batch (100/batch) | n/a (no batch push/ack) | 87568 items/s | new | one log write per batch op |
| KV single put+get | 2645-3443/s | 1911/s | unchanged path (nestd_kv untouched) | file per key, no fsync |
| KV fast put+get | n/a | 252953/s | new | ASYNC ETS write-back, durable only after flush/0 |
| KV fast put+get+flush | n/a | 2091/s | new | flush persists via nestd_kv |

Notes: queue_sync=true row is the power-loss durable queue mode (fsync per mutation); fsync is near-free on this host's /tmp, so that row does not predict fsync cost on real disk. Bench classes source). KV fast async numbers must not be quoted as durable throughput; the flush-included row is the durable comparison. CAS winners must be exactly 1 per run; any other count is a correctness violation, not a speed result.

Bench wall time: 47.8 s. Store dir and resident cells cleaned up on exit.
=SUPERVISOR REPORT==== 22-Dec-2026::21:45:32.875282 ===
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

