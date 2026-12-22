#!/usr/bin/env bash
# One-command production gate. Fails on first failure.
set -eu
cd "$(dirname "$0")/.."
echo "== make check (warnings) =="; make check
echo "== make test =="; make test
echo "== parity =="; make parity
echo "== test-cmds =="; bash scripts/test-cmds.sh
echo "== separate subsystems =="; bash scripts/test-separate.sh
echo "== chaos =="; bash scripts/chaos-check.sh
echo "== backup drill =="; bash scripts/backup-drill.sh
echo "== upgrade compat =="; bash scripts/upgrade-check.sh
echo "== partition soak (local) =="; bash scripts/partition-soak.sh
echo "== compose config =="
if command -v docker >/dev/null && docker compose version >/dev/null 2>&1; then
  NESTD_OPERATOR_SECRET=prod-check-operator-123456 NESTD_DATA_TOKEN=prod-check-data-123456789 \
  NESTD_ADMIN_TOKEN=prod-check-admin-12345678 NESTD_OPERATOR_TOKEN=prod-check-oper-123456789 \
  NESTD_BUCKET_SECRET=prod-check-bucket-123456 docker compose --profile prod config --quiet
  echo "compose prod config PASS"
else echo "SKIP docker compose absent (YAML checked in CI)"; fi
echo "== bench =="; bash scripts/bench-all.sh
echo "RESULT PASS prod-check"
