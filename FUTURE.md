# Future plan (not in 1.0.0, separate decisions)

1. UI: fleet/cell dashboard on existing HTTP API (same API as koto UI plan).
2. SQL optimisation: batched sqlite path is weakest bench (908/s); own nestd_sqlite package, statement cache, WAL tuning.
3. Real cloud bucket: S3/GCS/Azure live proof, workload identity (AWS/EKS), multipart deploy upload, retention GC delete mode.
4. Multi-host: 3+ node fleet soak, partition/fault injection on real hosts, peer mTLS rotation.
5. Security audit: external review, hostile multi-tenant boundary, operator auth mandatory mode.
6. Trademark/domain/GitHub org check for nestd before public launch; NOTICE/LICENSE final.
7. Packaging: Ubuntu .deb / systemd unit, signed release artifacts, SBOM.
8. Benchmark side-by-side same host vs celld binary if obtainable; publish methodology.
