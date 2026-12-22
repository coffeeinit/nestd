#!/usr/bin/env bash
# Thin CLI default fast path (v1.2.0): single python3 process.
exec python3 "$(dirname "$0")/nestd-fast.py" "$@"
