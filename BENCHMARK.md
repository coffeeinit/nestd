# Nestd benchmark

Date 2026-12-22 11:19 local, OTP 25, schedulers 4, single node, local file store (/tmp), no bucket/fleet. Each metric: 3 runs, median reported, runs in parentheses.

| Feature | celld published | Nestd measured (median) | workload | verdict |
|---|---|---|---|---|
| Warm cell request p50 (1000 sends, resident) | 1.1 ms | 0.280 ms (runs 0.296/0.280/0.258) | similar: resident request, local store vs zero bucket ops | faster |
| Warm cell request p99 | 7 ms | 1.078 ms (runs 1.353/1.078/0.739) | similar | faster |
| Cold activation p50 (shed, then get_state, 100 cells) | not published | 0.398 ms (runs 0.398/0.433/0.255) | not-comparable: local state file vs bucket restore | not-comparable |
| Cell spawn (first send, fresh cell, 300/run) | not published | 1400 spawns/s (runs 1012/1400/1405) | not-comparable | not-comparable |
| Resident density (1000 resident cells) | 1000 resident / 8 GB node | 1000 cells, 32.0 MB proc mem, 33602 B/cell (runs 33602/27223/40777) | not-comparable: BEAM process mem only, no VM/SQLite page cache | not-comparable |
| Hibernated memory (100k hibernated procs) | inactive ~zero (bucket bytes) | 808 B/proc (runs 808/808/808) | not-comparable: hibernated BEAM proc vs evicted isolate | not-comparable |
| Durable local ack p50 (store put, no fsync) | bucket ack ~600 ms, fleet ~25 ms | 0.239 ms (runs 0.192/0.240/0.239) | not-comparable: local fsync-less file ack, not bucket proof | not-comparable |
| CAS claimants 50 (1 cell, distinct nodes) | 500 claimants, zero violations | winners/run 1/1/1, 113.0 ms median (runs 113.0/95.8/151.0 ms), 0 timeouts/exits | similar, smaller N, local store CAS | not-comparable: no published time |
| CAS claimants 500 (1 cell, distinct nodes) | 500 claimants, zero violations | winners/run 1/1/1, 3278.9 ms median (runs 3319.1/2817.0/3278.9 ms), 0 timeouts/exits | same N, local store CAS vs bucket CAS | not-comparable: no published time |
| Queue single push+pull+ack (append-log, write-acked, no fsync) | not published | 14390 items/s (runs 18337/12349/14390) | not-comparable | not-comparable |
| Queue batch push_batch+pull_batch+ack_batch (100/batch) | not published | 752502 items/s (runs 237727/752502/758783) | not-comparable | not-comparable |
| Queue single, queue_sync=true (fsync per op) | not published | 10974 items/s (runs 14649/5442/10974) | not-comparable: power-loss durable mode | not-comparable |
| KV single put+get (file per key) | not published | 2662 put+get/s (runs 3433/2662/2344) | not-comparable | not-comparable |
| KV fast put+get (ETS write-back, async, flush excluded) | not published | 379427 put+get/s (runs 369843/379427/388992) | not-comparable: not durable until flush | not-comparable |
| KV fast put+get+flush (2000 keys, flush included) | not published | 3832 put+get/s (runs 4493/3331/3832) | not-comparable: durable at KV file level after flush | not-comparable |
| SQL insert+select (generic table API, 200/run) | not published | 883 insert+select/s (runs 809/883/958) | not-comparable | not-comparable |
| WS echo roundtrip (1 conn, masked frames, state JSON reply) | not published | 1201 echo/s (runs 1218/1039/1201) | not-comparable | not-comparable |
| Snapshot pack (4 MiB, zlib+sha256 chunks) | not published | 116.7 MB/s (runs 116.7/108.1/126.3) | not-comparable | not-comparable |
| Snapshot unpack (4 MiB, verified) | not published | 286.1 MB/s (runs 128.3/286.1/326.3) | not-comparable | not-comparable |
| LTX encode (512 pages x 4 KiB, zlib+sha256) | not published | 24853 pages/s (runs 12591/24853/25907) | not-comparable | not-comparable |
| LTX decode (512 pages x 4 KiB, verified) | not published | 59583 pages/s (runs 59500/59583/62462) | not-comparable | not-comparable |
| S3 SigV4 sign (local signing only, no HTTP) | not published | 25406 sign/s (runs 12685/25406/25658) | not-comparable | not-comparable |
| Docker backend start/exec | not published | real alpine start 299 ms via compat socket; verify-docker.sh | not-comparable | real |
| Fleet (multi-node cells + WS, node loss) | 10 nodes, 10k cells, 20k WS, 11 s tail after 2-node loss | not measured here (single node, no bucket) | not-comparable | not-comparable |

## Before/after optimisation (queue + KV)

Before: single-run numbers from the previous BENCHMARK.md on this host class (queue 771-1172 items/s across v0.2.1/v0.3.0, KV 2645-3443 put+get/s). After: median of 3 above. Host is noisy; treat ratios as approximate.

| Path | before | after (median) | change | durability |
|---|---|---|---|---|
| Queue single push+pull+ack | 771-1172 items/s | 14390 items/s | 12.3-18.7x | write-acked append log, no fsync (same level as old rename, no fsync) |
| Queue batch (100/batch) | n/a (no batch push/ack) | 752502 items/s | new | one log write per batch op |
| KV single put+get | 2645-3443/s | 2662/s | unchanged path (nestd_kv untouched) | file per key, no fsync |
| KV fast put+get | n/a | 379427/s | new | ASYNC ETS write-back, durable only after flush/0 |
| KV fast put+get+flush | n/a | 3832/s | new | flush persists via nestd_kv |

Notes: queue_sync=true row is the power-loss durable queue mode (fsync per mutation); fsync is near-free on this host's /tmp, so that row does not predict fsync cost on real disk. Bench classes source). KV fast async numbers must not be quoted as durable throughput; the flush-included row is the durable comparison. CAS winners must be exactly 1 per run; any other count is a correctness violation, not a speed result.

Bench wall time: 30.6 s. Store dir and resident cells cleaned up on exit.
=SUPERVISOR REPORT==== 22-Dec-2026::11:20:12.228204 ===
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


## Bucket: SeaweedFS 4.59 (Go) replaces MinIO

`minio/minio` removed from Docker Hub, quay anonymous pull 401,
so compose bucket is `chrislusf/seaweedfs:4.59` (`weed server -s3`,
port 8333). Proven here with the real 4.59 binary (OTP 26 client):
`nestd_bucket_store:diagnose` ok x2, `nestd_s3:diagnose` ok,
If-None-Match create + second create conflict, If-Match epoch
1->2 CAS (ETag changed; SeaweedFS If-Match PUT returns no ETag
header, nestd_s3 now HEAD-fetches it), stale If-Match conflict,
read-back epoch 2 = output-gate proof, delete/gone. Conditional
PUT+delete x20 localhost: median ~2.9 ms, p95 ~3.4 ms, one
29.1 ms outlier. Not comparable to cloud bucket ack (~600 ms
celld published): localhost, single node.
