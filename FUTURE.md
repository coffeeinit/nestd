# Future plan (separate decisions; engine only, no UI by Jana direction)

Status 1.2.0: fleet soak (3 nodes/10k cells/2k WS, local +
SeaweedFS bucket) done; operator+data auth mandatory default
done; SQL batch/pool done. Remaining below.

1. UI: explicitly out of scope (engine only). API stays CLI/HTTP/WS.
2. SQL optimisation: batched sqlite path is weakest bench (908/s); own nestd_sqlite package, statement cache, WAL tuning.
3. Real cloud bucket: S3/GCS/Azure live proof, workload identity (AWS/EKS), multipart deploy upload, retention GC delete mode.
4. Multi-host real hosts: partition/fault injection beyond localhost soak, peer mTLS rotation.
5. Security: external review fixes applied 1.2.0 (data auth, compose fail-closed, localhost bind); hostile multi-tenant boundary + full audit still future.
6. Trademark/domain check for nestd still pending (GitHub repo coffeeinit/nestd live, Apache-2.0 LICENSE in repo; no trademark clearance claimed).
7. Packaging: Ubuntu .deb / systemd unit, signed release artifacts, SBOM.
8. Benchmark side-by-side same host vs celld binary if obtainable; publish methodology.
