# Upstream celld issues mapped — NOT nestd bugs (final audit, 2026-12-22)

These are **celld** GitHub issues reviewed for lessons; they are
not open nestd defects. Each row states nestd behaviour/status.

Source: denoland/celld GitHub issues page (archived repo; search
index showed 105 open at last crawl). Only issues with numbers/
titles actually seen are cited. Mapping = nestd behaviour, not
copied code. JS/V8/Node-compat issues are out of locked scope
(worker code runs in Docker guest, no JS engine in daemon).

| Issue | Title (short) | nestd |
|---|---|---|
| #329 | WS attachment lost on new deployment | WS park/wake + attachment state in cell; deploy generation flip keeps resident cells. Tested v6. |
| #328 | Idle node reads whole store every 10s/60s | Ownership/alarm scans are prefix-list + resident index, no whole-store read; waker scans alarms only. |
| #327 | Non-ASCII request headers dropped | Headers kept as binaries end-to-end (nestd_http parse_headers); no ASCII filter. |
| #326 | node:crypto scrypt not implemented | Out of scope: guest Docker image provides node crypto. |
| #243 | dev does not read .env | nestd_env ${ENV} expansion + .env-style OS env; config strict. |
| #242 | webSocketMessage blocks later messages | Fixed upstream v0.6.1; nestd WS handler per-connection process, order kept, no head-of-line block. |
| #240 | Epoch GC / LTX retention | Added final: `cell gc --dry-run` lists superseded epoch keys; deploy prune. Retention delete = operator-run. |
| #236/#229 | WS send order / frames during handler | Per-socket ordered send queue. |
| #228 | Re-armed alarm fires on time | Alarm timer reset on set_alarm; waker scan backstop. |
| #233 | Unfinished kv.list blocks writes | Paged KV list, no read lock held between pages. |
| #232 | Object list non-ASCII/% keys | Keys are binaries, no percent decode on list. |
| (open) | Permanent cell deletion | Added final: `cell delete` + router delete_cell/3, tested v7. |
| (open) | Deploy list/preview/rollback/prune | Added final: deploy list + prune (never current/previous), rollback existed. Tested v7. |
| (open) | Secret support | nestd_secrets + env expansion + redaction, operator HMAC. |
| (open) | Node identity for bundle | Health returns node id; NESTD node_id config. Added final. |
| (open) | Operator routes reachable from worker code | Operator routes HMAC-signed when secret set; worker in Docker, egress deny-default allowlist. |
| (open) | Sandbox pause/resume | Docker pause/unpause/commit proven v0.6. |
| (open) | TCP ingress for containers | Docker port publish proven; raw TCP = published port. |
| (open) | Cross-isolate RPC | nestd_rpc + pg/dist routing. |
| (open) | Poison-pill isolation | Per-cell supervision, restart strategies, backpressure shed. |
| (open) | Alarm after restart fires only at 60s scan | Waker loads due alarms at boot, scan is backstop. |
| (open) | Output gate ~140 writes/s, DurabilityUnproven | Gate proof vs SeaweedFS 4.59 + earlier MinIO 19/19; batching in queue/KV. Real-cloud throughput = future plan. |
| (open) | Deploy image tar needs multipart | Out of scope v1: deploy bundle is app dir tar to bucket; GB images via Docker registry pull. |
| (open) | TLA specs included? | spec/ + exhaustive explorer 146k states. |
| (open) | OTLP service.version / trace context | nestd_otlp exporter + nestd_trace spans; version 1.0.0. |
| (open) | Cron edge cases (L-2W, year 10000, i64 max) | nestd_cron_expr bounded next-fire; exotic L/W forms out of scope, documented. |
| (open) | Static assets dir/index.html | nestd_assets index resolution. |
| (open) | Self-fence on lease renewal rejection | Lease renew CAS + epoch fencing; stale epoch writes rejected. |
| (open) | Multiple workers one dev session | Multi-app isolation in one daemon. |
| (open) | AWS workload identity / EKS pod identity | Out of scope v1: static bucket keys via env; future plan. |
| (open) | Managed control plane / safe retirement | Self-hosted control off by default, drain token; no phone-home. |
| (open) | JS semantics (fetch stream, AbortSignal, timers, scrypt, gzip) | Out of scope: guest Docker runtime owns JS semantics. |

