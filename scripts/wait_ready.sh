#!/usr/bin/env bash
set -e
DIR="$(cd "$(dirname "$0")" && pwd)"
if command -v python3 >/dev/null 2>&1; then
    python3 "$DIR/wait_ready.py" "$@"
else
    python "$DIR/wait_ready.py" "$@"
fi
