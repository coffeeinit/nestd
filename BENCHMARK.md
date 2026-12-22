# Nestd benchmark

Date 2026-12-22 13:34 local, OTP 25, schedulers 4, single node, local file store (/tmp), no bucket/fleet. Each metric: 3 runs, median reported, runs in parentheses.

| Feature | celld published | Nestd measured (median) | workload | verdict |
|---|---|---|---|---|
| Warm cell request p50 (1000 sends, resident) | 1.1 ms | 0.316 ms (runs 0.335/0.316/0.262) | similar: resident request, local store vs zero bucket ops | faster |
| Warm cell request p99 | 7 ms | 1.371 ms (runs 2.825/1.371/1.008) | similar | faster |
| Cold activation p50 (shed, then get_state, 100 cells) | not published | 0.175 ms (runs 0.175/0.184/0.145) | not-comparable: local state file vs bucket restore | not-comparable |
| Cell spawn (first send, fresh cell, 300/run) | not published | 2331 spawns/s (runs 2132/2331/2599) | not-comparable | not-comparable |
| Resident density (1000 resident cells) | 1000 resident / 8 GB node | 1000 cells, 51.2 MB proc mem, 53687 B/cell (runs 53679/53687/53687) | not-comparable: BEAM process mem only, no VM/SQLite page cache | not-comparable |
| Hibernated memory (100k hibernated procs) | inactive ~zero (bucket bytes) | 808 B/proc (runs 808/808/808) | not-comparable: hibernated BEAM proc vs evicted isolate | not-comparable |
| Durable local ack p50 (store put, no fsync) | bucket ack ~600 ms, fleet ~25 ms | 0.089 ms (runs 0.094/0.089/0.085) | not-comparable: local fsync-less file ack, not bucket proof | not-comparable |
| CAS claimants 50 (1 cell, distinct nodes) | 500 claimants, zero violations | winners/run 1/1/1, 7.4 ms median (runs 7.4/6.3/9.5 ms), 0 timeouts/exits | similar, smaller N, local store CAS | not-comparable: no published time |
| CAS claimants 500 (1 cell, distinct nodes) | 500 claimants, zero violations | winners/run 1/1/1, 181.0 ms median (runs 182.9/27.2/181.0 ms), 0 timeouts/exits | same N, local store CAS vs bucket CAS | not-comparable: no published time |
| Queue single push+pull+ack (append-log, write-acked, no fsync) | not published | 20811 items/s (runs 20811/17118/23728) | not-comparable | not-comparable |
| Queue batch push_batch+pull_batch+ack_batch (100/batch) | not published | 723903 items/s (runs 211073/723903/775976) | not-comparable | not-comparable |
| Queue single, queue_sync=true (fsync per op) | not published | 18735 items/s (runs 21749/18735/6391) | not-comparable: power-loss durable mode | not-comparable |
| KV single put+get (file per key) | not published | 4258 put+get/s (runs 4258/4383/3479) | not-comparable | not-comparable |
| KV fast put+get (ETS write-back, async, flush excluded) | not published | 352212 put+get/s (runs 352212/389211/309876) | not-comparable: not durable until flush | not-comparable |
| KV fast put+get+flush (2000 keys, flush included) | not published | 5980 put+get/s (runs 6357/5980/3942) | not-comparable: durable at KV file level after flush | not-comparable |
| SQL insert+select (generic table API, 200/run) | not published | 2887 insert+select/s (runs 2887/2618/4478) | not-comparable | not-comparable |
| SQL insert_batch+select (500 rows/batch, v1.2.0) | not published | 1086957 rows/s (runs 956023/1086957/1144165) | not-comparable | not-comparable |
| Output gate group commit (100 replies, 5ms proof, v1.2.0) | bucket ack ~600 ms, fleet ~25 ms | 1 proofs/100 replies, 6.7 ms wall (runs 7/6/7) | proof coalesced per cell+epoch; local proof fun, not bucket | not-comparable |
| WS echo roundtrip (1 conn, masked frames, state JSON reply) | not published | 2009 echo/s (runs 2009/2211/1908) | not-comparable | not-comparable |
| Snapshot pack (4 MiB, zlib+sha256 chunks) | not published | 223.3 MB/s (runs 223.3/69.3/300.9) | not-comparable | not-comparable |
| Snapshot unpack (4 MiB, verified) | not published | 398.8 MB/s (runs 323.6/606.4/398.8) | not-comparable | not-comparable |
| LTX encode (512 pages x 4 KiB, zlib+sha256) | not published | 19379 pages/s (runs 6656/19379/25668) | not-comparable | not-comparable |
| LTX decode (512 pages x 4 KiB, verified) | not published | 48995 pages/s (runs 57016/48995/48225) | not-comparable | not-comparable |
| S3 SigV4 sign (local signing only, no HTTP) | not published | 26202 sign/s (runs 17828/26809/26202) | not-comparable | not-comparable |
| Docker backend start/exec | not published | real alpine start 299 ms via compat socket; verify-docker.sh | not-comparable | real |
| Fleet (multi-node cells + WS, node loss) | 10 nodes, 10k cells, 20k WS, 11 s tail after 2-node loss | scripts/fleet-soak.sh: 3 nodes, 10k cells, WS, kill owner (see SOAK.md) | not-comparable | not-comparable |

## Before/after optimisation (queue + KV)

Before: single-run numbers from the previous BENCHMARK.md on this host class (queue 771-1172 items/s across v0.2.1/v0.3.0, KV 2645-3443 put+get/s). After: median of 3 above. Host is noisy; treat ratios as approximate.

| Path | before | after (median) | change | durability |
|---|---|---|---|---|
| Queue single push+pull+ack | 771-1172 items/s | 20811 items/s | 17.8-27.0x | write-acked append log, no fsync (same level as old rename, no fsync) |
| Queue batch (100/batch) | n/a (no batch push/ack) | 723903 items/s | new | one log write per batch op |
| KV single put+get | 2645-3443/s | 4258/s | unchanged path (nestd_kv untouched) | file per key, no fsync |
| KV fast put+get | n/a | 352212/s | new | ASYNC ETS write-back, durable only after flush/0 |
| KV fast put+get+flush | n/a | 5980/s | new | flush persists via nestd_kv |

Notes: queue_sync=true row is the power-loss durable queue mode (fsync per mutation); fsync is near-free on this host's /tmp, so that row does not predict fsync cost on real disk. Bench classes source). KV fast async numbers must not be quoted as durable throughput; the flush-included row is the durable comparison. CAS winners must be exactly 1 per run; any other count is a correctness violation, not a speed result.

Bench wall time: 16.7 s. Store dir and resident cells cleaned up on exit.
=SUPERVISOR REPORT==== 22-Dec-2026::13:34:33.276985 ===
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

