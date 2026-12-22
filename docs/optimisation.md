# Optimisation pass v0.3.0
Batching: sqlite exec_batch one port call per transaction, queue pull_batch,
fleet group commit, OTLP batch. ETS caches: paged page cache, telemetry,
wasm registry, nonce table. Binary slices: paged pread, snap chunks,
objects range, WAL binary pattern match. Connection reuse: httpc profile
keepalive for S3/OCI/OTLP, peer TCP persistent frames. Hibernate: cell
idle stop + WS park. SQLite: batched port, WAL, dirty scheduler note:
if esqlite NIF adopted set +SDio to cores*4 and batch per turn.
Compile: erlc -Wall clean target in Makefile check target.
