# nestd bug list — fixed status (v1.2.0)

Jana's 14-bug list, each with a regression test in
`test/nestd_v10_tests.erl` (`v10 b01..b14`, run by `make test`).

| # | Bug | Fix | Test | Status |
|---|---|---|---|---|
| 1 | Operator API open without auth | Operator + data auth default-on, secret auto-generated 0600, unsigned = 401 | b01 | fixed |
| 2 | Daemon ignored `NESTD_OPERATOR_SECRET` | `nestd_app` loads env + `nestd.yml operator_secret` | b02 | fixed |
| 3 | Data routes unauthenticated, public bind | Bearer/HMAC on all data routes; HTTP/WS bind 127.0.0.1 default (`NESTD_BIND` to change); compose ports 127.0.0.1 | b03 | fixed |
| 4 | `store:list` wildcard broke `*?[]` keys | Recursive directory walk, no wildcard interpretation; delete read-back verified | b04 | fixed |
| 5 | WS no token/origin check | `?token=`/Bearer required; Origin must match Host or `NESTD_WS_ORIGINS` | b05 | fixed |
| 6 | Invalid JSON crashed/200 | Strict decode, 400 `invalid_json`, daemon stays up | b06 | fixed |
| 7 | No queue ack/nack HTTP routes | `POST /queue/:name/ack|nack {id}` | b07 | fixed |
| 8 | Cell history unbounded | History cap (default 1000, `cell_history_cap`), state paging `?offset=&limit=` | b08 | fixed |
| 9 | Rate/backpressure/breaker not wired | HTTP data routes rate-limited 429 + in-flight shed 503; RPC via circuit breaker; WS conn rate limit | b09 | fixed |
| 10 | `./..` keys accepted | Dot/`%2e`/backslash segments = 400 `bad_key` | b10 | fixed |
| 11 | Query string broke routing | Query stripped before routing, parsed for paging | b11 | fixed |
| 12 | Content-Length not validated | Duplicate/invalid/negative = 400 | b12 | fixed |
| 13 | Unknown cell state activated cell | `peek_state` resident/persisted only, unknown = 404, no activation | b13 | fixed |
| 14 | No header/time/connection limits | 64 KB head, 100 headers, 8 KB header line, 5 s recv timeout, max connections cap | b14 | fixed |

Honest limits: single shared secret (no per-user RBAC), no TLS
termination (put a proxy in front for public exposure), rate
limit is per route-class not per client IP yet.

## Deep-audit findings (v1.2.1)

Regression tests: `test/nestd_v11_tests.erl` (22 tests, a1..m).

| ID | Finding | Status |
|---|---|---|
| A1 | Data token separate from operator secret (+fallback path restriction) | fixed |
| A2 | Fake backend gate + backend allowlist, no list_to_atom | fixed |
| A3 | Container hardened defaults, operator opts, loopback ports | fixed |
| A4 | Short/empty secret fail-closed, strict config, all keys applied | fixed |
| A5 | WS constant-time, fragment cap, max conn, masking, segments | fixed |
| A6 | Egress https-only, no redirect, CIDR/IPv6/encoded-IP deny | fixed |
| A7 | Fence 409 verify Internal/driver/subnet | fixed |
| A8 | Secrets empty-key/plain-refuse/AAD name+version/typed errors | fixed |
| B1 | Ownership claim/epoch/guarded persist/renew/self-fence | fixed |
| B2/B3 | Store fsync, atomic CAS-create, corrupt typed | fixed |
| B4/B5 | Guarded write expiry+node, acked-watermark reads | fixed |
| B6 | SQL atomic base, CRC log, locks, tx abort, batch errors | fixed |
| B7 | Queue lock, pull validation, unknown ack, safe term decode | fixed (no delivery token; unknown-ack + validation instead) |
| B9/B10 | Waker fleet hints, fire-then-delete, negative ms reject | fixed |
| B16 | SQLite ambiguous timeout never re-executed, busy_timeout | fixed |
| B17/B18 | KV tombstone LWW, kv_fast generation race | fixed |
| B19 | Deploy CAS gen, sha verify, rollback keeps sha | fixed |
| B20 | Backup excludes secret, atomic, restore empty only | fixed |
| B21 | S3 missing ETag ambiguous, 409 conflict, key encoding | fixed |
| B22 | Gate epoch join, DOWN notify, proof timeout | fixed |
| C1-C7 | Compose/CI/run-ubuntu/publish/parity/Dockerfile/SeaweedFS | fixed |
| D1/D3 | CLI fallback only pre-send refused; bench honesty | fixed |
| M | HTTP/JSON/assets/store modes/nft/metrics/LICENSE/systemd/escript | fixed |

Honest unfixed / limits:
- S3 backends must return ETag on conditional PUT; a backend
  that omits it (some SeaweedFS versions) now fails diagnose
  as ambiguous instead of HEAD-adopting. Verify on your bucket.
- Secrets written before 1.2.1 use legacy AAD and decrypt once
  for migration; rotate them to get name+version binding.
- Queue ack has no per-delivery token (unknown ack is an error).
- No TLS termination, no per-user RBAC (two shared credentials).
- Multi-host partition soak unproven; trademark clearance not done.
