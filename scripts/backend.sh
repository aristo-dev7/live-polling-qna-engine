#!/usr/bin/env bash
# Run the Go backend with the repo .env loaded.
set -euo pipefail

ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
cd "$ROOT/backend"

if [ -f "$ROOT/.env" ]; then
  set -a
  # shellcheck disable=SC1091
  . "$ROOT/.env"
  set +a
fi

echo "[backend] starting on ${PORT:-8080} (redis=${REDIS_ADDR:-localhost:6379})"
exec go run ./cmd/server
