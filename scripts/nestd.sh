#!/usr/bin/env bash
# Default nestd entry: thin daemon client first, escript fallback
# (inside nestd-fast.py). dev/help go straight to escript.
exec bash "$(dirname "$0")/nestd-fast.sh" "$@"
