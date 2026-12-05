#!/usr/bin/env bash
# Show container status/health plus live Redis and PostgreSQL readiness checks.
set -euo pipefail

ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
cd "$ROOT"

echo "== Containers =="
docker compose ps

echo
echo "== Health =="
for svc in redis postgres; do
  cid="$(docker compose ps -q "$svc" 2>/dev/null || true)"
  if [ -z "$cid" ]; then
    echo "  $svc: not running"
    continue
  fi
  status="$(docker inspect -f '{{if .State.Health}}{{.State.Health.Status}}{{else}}none{{end}}' "$cid" 2>/dev/null || echo unknown)"
  echo "  $svc: $status"
done

echo
echo "== Redis PING =="
docker compose exec -T redis redis-cli ping 2>&1 || echo "  redis unreachable"

echo
echo "== PostgreSQL =="
docker compose exec -T postgres pg_isready -U postgres -d polling 2>&1 || echo "  postgres unreachable"
