# nestd 1.1.0 — scope closed

Locked scope: Ubuntu only, Docker only (Engine API socket,
Podman compat socket same API), app name nestd, cell/fleet/daemon
terms unchanged. No microVM backend, no other OS, no JS engine
in daemon, no phone-home control plane.

Parity: 87/87 (PASS 82, BETTER 5) vs celld 0.6.3 behaviour
checklist. Final audit gaps closed in 1.0.0: permanent cell
delete, cell gc --dry-run, deploy list/prune, well-known health
+ node identity, request body limit (max_body_bytes, 413),
version command, branding grep-clean.

Security defaults: egress deny-by-default allowlist, private/
metadata ranges always denied, operator HMAC + replay guard
when secret set, secrets redacted, strict config unknown-key
rejection, bucket CAS + epoch fencing authority (distribution
is transport only), feature flags off = typed error.

Release gate: make test, make parity, make bench, clean
re-extract test, compose YAML valid. Real Docker host proof:
scripts/verify-docker.sh. Real bucket: scripts/verify-bucket.sh
(SeaweedFS 4.59 in compose; MinIO image removed from Docker Hub). No further updates planned in this scope;
future work is FUTURE.md, separate decision.
