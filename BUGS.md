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
