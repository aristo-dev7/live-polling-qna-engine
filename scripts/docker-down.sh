#!/usr/bin/env bash
# Stop the stack. Pass --volumes (or -v) to also delete Redis/Postgres data.
set -euo pipefail

ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
cd "$ROOT"

if [ "${1:-}" = "-v" ] || [ "${1:-}" = "--volumes" ]; then
  echo "[docker-down] Stopping stack and deleting volumes (all data will be lost)..."
  docker compose down -v
else
  echo "[docker-down] Stopping stack (data preserved in named volumes)..."
  docker compose down
fi
