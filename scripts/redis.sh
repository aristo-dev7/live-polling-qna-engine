#!/usr/bin/env bash
# Run redis-cli inside the compose Redis container.
#   ./scripts/redis.sh                 # interactive shell
#   ./scripts/redis.sh ping
#   ./scripts/redis.sh KEYS 'poll:*'
#   ./scripts/redis.sh HGETALL 'poll:abc:counts'
set -euo pipefail

ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
cd "$ROOT"

if ! docker compose ps -q redis >/dev/null 2>&1 || [ -z "$(docker compose ps -q redis)" ]; then
  echo "[redis] Redis container is not running. Start it with ./scripts/docker-up.sh" >&2
  exit 1
fi

exec docker compose exec redis redis-cli "$@"
