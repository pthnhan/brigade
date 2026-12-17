#!/usr/bin/env bash
# Khởi động UI local: ./start.sh  (mặc định http://127.0.0.1:8765)
set -euo pipefail
cd "$(dirname "$0")"
command -v uv >/dev/null || { echo "Cần cài uv: brew install uv"; exit 1; }
exec uv run python -m brigade.server "$@"
