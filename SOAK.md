# Fleet soak (1.2.0)

Script: `bash scripts/fleet-soak.sh`
Env: `NESTD_SOAK_CELLS` (10000), `NESTD_SOAK_WS` (2000),
`NESTD_BUCKET_ENDPOINT/BUCKET/ACCESS/SECRET` for SeaweedFS
bucket backend; unset = shared local store (labelled in output).

Measured 2026-12-22, this host, SeaweedFS 4.59 bucket backend:
3 peer nodes, 10,000 cells created in 9,555 ms (1,046/s),
resident 10,000, WS 2,000/2,000 connected, owner epoch 1 acked
write, owner node killed, survivor takeover epoch 1→2 in 29 ms,
acked writes present, 100-cell sample readable. RESULT PASS.

Honest limits: single host (peer nodes, not separate machines),
cell state files on shared local store, bucket carries
ownership/lease/proven-state CAS. Multi-host partition soak is
future work (FUTURE.md).
