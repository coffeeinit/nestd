#!/bin/sh
# Verify a real S3-compatible bucket honours the conditional
# writes nestd fleet safety depends on (If-None-Match: * create,
# If-Match: <etag> CAS, stale-etag rejection). Per-step PASS/FAIL;
# exit 0 only if every step passes. A FAIL on a conditional step
# means the bucket is NOT qualified for store_backend: bucket --
# do not run fleet mode against it.
#
# Required env:
#   NESTD_S3_ENDPOINT   e.g. http://127.0.0.1:8333
#   NESTD_S3_BUCKET     bucket (SeaweedFS auto-creates on upload)
#   AWS_ACCESS_KEY_ID / AWS_SECRET_ACCESS_KEY
# Optional: AWS_DEFAULT_REGION (default us-east-1), AWS_CLI (aws)
#
# Local SeaweedFS (Go, default bucket in docker-compose.yml;
# MinIO images were removed from Docker Hub):
#   docker compose up -d seaweedfs
#   # bucket auto-created on first admin upload
#   NESTD_S3_ENDPOINT=http://127.0.0.1:8333 NESTD_S3_BUCKET=nestd \
#   AWS_ACCESS_KEY_ID=nestd \
#   AWS_SECRET_ACCESS_KEY=<bucket-secret> \
#     sh scripts/verify-bucket.sh
#
# LocalStack:
#   docker run -d --name nestd-localstack -p 4566:4566 \
#     localstack/localstack
#   AWS_ACCESS_KEY_ID=test AWS_SECRET_ACCESS_KEY=test \
#     aws --endpoint-url http://127.0.0.1:4566 s3 mb s3://nestd
#   NESTD_S3_ENDPOINT=http://127.0.0.1:4566 NESTD_S3_BUCKET=nestd \
#   AWS_ACCESS_KEY_ID=test AWS_SECRET_ACCESS_KEY=test \
#     sh scripts/verify-bucket.sh
#
# Note: conditional-write support varies by S3 clone/version;
# this probe is the qualification test, not an assumption.
# On PASS, nestd.yml fleet config is:
#   store_backend: bucket
#   bucket_endpoint: <endpoint>
#   bucket: <bucket>
#   bucket_access: <access key>
#   bucket_secret: <secret key>
#   bucket_region: <region>
set -u

AWS=${AWS_CLI:-aws}
export AWS_DEFAULT_REGION=${AWS_DEFAULT_REGION:-us-east-1}
FAILURES=0
STEP=0

pass() { STEP=$((STEP + 1)); echo "PASS step $STEP: $1"; }
fail() {
    STEP=$((STEP + 1)); FAILURES=$((FAILURES + 1))
    echo "FAIL step $STEP: $1"
}

# --- step: environment ---------------------------------------------
MISSING=""
for VAR in NESTD_S3_ENDPOINT NESTD_S3_BUCKET AWS_ACCESS_KEY_ID \
           AWS_SECRET_ACCESS_KEY; do
    eval "VALUE=\${$VAR:-}"
    [ -n "$VALUE" ] || MISSING="$MISSING $VAR"
done
if [ -n "$MISSING" ]; then
    fail "environment: missing$MISSING (see header for SeaweedFS/LocalStack setup)"
    echo "RESULT FAIL ($FAILURES failing step(s)); bucket NOT qualified"
    exit 1
fi
pass "environment: endpoint=$NESTD_S3_ENDPOINT bucket=$NESTD_S3_BUCKET region=$AWS_DEFAULT_REGION"

# --- step: aws cli present ------------------------------------------
if command -v "$AWS" >/dev/null 2>&1; then
    pass "aws cli present ($AWS)"
else
    fail "aws cli present: '$AWS' not found (install awscli or set AWS_CLI)"
    echo "RESULT FAIL ($FAILURES failing step(s)); bucket NOT qualified"
    exit 1
fi

KEY="probe/nestd-diagnose-$$"
TMP=$(mktemp -d)
trap 'rm -rf "$TMP"; "$AWS" --endpoint-url "$NESTD_S3_ENDPOINT" s3api delete-object --bucket "$NESTD_S3_BUCKET" --key "$KEY" >/dev/null 2>&1 || true' EXIT INT TERM
printf 'one' > "$TMP/one.txt"
printf 'two' > "$TMP/two.txt"
printf 'three' > "$TMP/three.txt"

s3api() { "$AWS" --endpoint-url "$NESTD_S3_ENDPOINT" s3api "$@"; }
# Retry transient 5xx/network only (never conditional conflicts):
s3api_retry() { i=1; while [ $i -le 3 ]; do OUT=$(s3api "$@" 2>"$TMP/err") && { printf '%s' "$OUT"; return 0; }; grep -qiE 'PreconditionFailed|412|ConditionalRequestConflict' "$TMP/err" && return 1; sleep $i; i=$((i+1)); done; return 1; }
# aws prints ETag JSON-escaped: {"ETag": "\"abc\""}; normalise
# to the quoted etag value If-Match expects.
etag_of() {
    CLEAN=$(tr -d '\\')
    E=$(printf '%s' "$CLEAN" | sed -n 's/.*"ETag"[^:]*:[[:space:]]*"\("[^"]*"\)".*/\1/p' | head -n 1)
    [ -n "$E" ] || E=$(printf '%s' "$CLEAN" | sed -n 's/.*"ETag"[^:]*:[[:space:]]*"\([^"]*\)".*/\1/p' | head -n 1)
    printf '%s' "$E"
}

# --- step: bucket reachable -----------------------------------------
s3api create-bucket --bucket "$NESTD_S3_BUCKET" >/dev/null 2>&1 || true
if s3api head-bucket --bucket "$NESTD_S3_BUCKET" >/dev/null 2>"$TMP/err"; then
    pass "bucket reachable (head-bucket)"
else
    fail "bucket reachable (head-bucket): $(cat "$TMP/err")"
    echo "RESULT FAIL ($FAILURES failing step(s)); bucket NOT qualified"
    exit 1
fi

# --- step: conditional create (If-None-Match: *) ---------------------
OUT=$(s3api_retry put-object --bucket "$NESTD_S3_BUCKET" --key "$KEY" \
        --body "$TMP/one.txt" --if-none-match '*')
ETAG1=$(printf '%s' "$OUT" | etag_of)
# SeaweedFS may omit ETag on conditional PUT: HEAD fallback.
if [ -z "$ETAG1" ]; then
    OUT=$(s3api head-object --bucket "$NESTD_S3_BUCKET" --key "$KEY" 2>/dev/null)
    ETAG1=$(printf '%s' "$OUT" | etag_of)
fi
if [ -n "$ETAG1" ]; then
    pass "conditional create applies, ETag=$ETAG1"
else
    fail "conditional create applies: no ETag in output: $OUT $(cat "$TMP/err")"
fi

# --- step: second conditional create must conflict -------------------
if s3api put-object --bucket "$NESTD_S3_BUCKET" --key "$KEY" \
       --body "$TMP/two.txt" --if-none-match '*' >/dev/null 2>"$TMP/err"; then
    fail "conditional create conflict: second If-None-Match:* SUCCEEDED, store ignores conditionals"
else
    pass "conditional create conflict: second If-None-Match:* rejected"
fi

# --- step: read-back matches first write -----------------------------
if s3api get-object --bucket "$NESTD_S3_BUCKET" --key "$KEY" \
       "$TMP/got.txt" >/dev/null 2>"$TMP/err" \
   && [ "$(cat "$TMP/got.txt")" = "one" ]; then
    pass "read-back matches first write"
else
    fail "read-back matches first write: got '$(cat "$TMP/got.txt" 2>/dev/null)' $(cat "$TMP/err")"
fi

# --- step: If-Match with current ETag applies -------------------------
ETAG2=""
if [ -n "$ETAG1" ]; then
    OUT=$(s3api put-object --bucket "$NESTD_S3_BUCKET" --key "$KEY" \
            --body "$TMP/two.txt" --if-match "$ETAG1" 2>"$TMP/err")
    ETAG2=$(printf '%s' "$OUT" | etag_of)
    if [ -z "$ETAG2" ]; then
        OUT=$(s3api head-object --bucket "$NESTD_S3_BUCKET" --key "$KEY" 2>/dev/null)
        ETAG2=$(printf '%s' "$OUT" | etag_of)
    fi
fi
if [ -n "$ETAG2" ] && [ "$ETAG2" != "$ETAG1" ]; then
    pass "If-Match current ETag applies, ETag $ETAG1 -> $ETAG2"
else
    fail "If-Match current ETag applies: output '$OUT' $(cat "$TMP/err")"
fi

# --- step: If-Match with stale ETag must conflict ----------------------
if [ -n "$ETAG1" ] && s3api put-object --bucket "$NESTD_S3_BUCKET" \
       --key "$KEY" --body "$TMP/three.txt" --if-match "$ETAG1" \
       >/dev/null 2>"$TMP/err"; then
    fail "If-Match stale ETag conflict: stale CAS SUCCEEDED, store ignores conditionals"
else
    pass "If-Match stale ETag conflict: rejected"
fi

# --- step: delete removes ----------------------------------------------
if s3api delete-object --bucket "$NESTD_S3_BUCKET" --key "$KEY" \
       >/dev/null 2>"$TMP/err"; then
    pass "delete removes probe key"
else
    fail "delete removes probe key: $(cat "$TMP/err")"
fi

# --- step: gone after delete --------------------------------------------
if s3api head-object --bucket "$NESTD_S3_BUCKET" --key "$KEY" \
       >/dev/null 2>"$TMP/err"; then
    fail "gone after delete: head-object still succeeds"
else
    pass "gone after delete: head-object rejected"
fi

# --- result ---------------------------------------------------------------
if [ "$FAILURES" -eq 0 ]; then
    echo "RESULT PASS ($STEP steps): bucket honours conditional writes, qualified for store_backend: bucket"
    echo "Next: two nestd nodes, same bucket config, kill owner, check takeover epoch+1."
    exit 0
else
    echo "RESULT FAIL ($FAILURES of $STEP steps failed): bucket NOT qualified for store_backend: bucket"
    exit 1
fi
