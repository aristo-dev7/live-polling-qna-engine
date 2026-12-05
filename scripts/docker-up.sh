#!/usr/bin/env bash
# Start the Docker daemon if needed, then bring up Redis + PostgreSQL and
# wait until both report healthy.
set -euo pipefail

ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
cd "$ROOT"

log() { printf '\033[1;34m[docker-up]\033[0m %s\n' "$*"; }
die() { printf '\033[1;31m[docker-up] ERROR:\033[0m %s\n' "$*" >&2; exit 1; }

ensure_daemon() {
  if docker info >/dev/null 2>&1; then
    log "Docker daemon is running."
    return
  fi

  log "Docker daemon not reachable; trying to start it..."
  if command -v systemctl >/dev/null 2>&1; then
    sudo systemctl start docker || true
  fi

  for _ in $(seq 1 30); do
    if docker info >/dev/null 2>&1; then
      log "Docker daemon started."
      return
    fi
    sleep 1
  done

  die "Could not start the Docker daemon. Start it manually, e.g.:
       sudo systemctl start docker
     or run 'sudo dockerd' in another terminal."
}

wait_healthy() {
  local svc="$1" cid status
  cid="$(docker compose ps -q "$svc" 2>/dev/null || true)"
  if [ -z "$cid" ]; then
    die "Service '$svc' is not running (no container). Check 'docker compose logs $svc'."
  fi

  log "Waiting for '$svc' to become healthy..."
  for _ in $(seq 1 60); do
    status="$(docker inspect -f '{{if .State.Health}}{{.State.Health.Status}}{{else}}none{{end}}' "$cid" 2>/dev/null || echo missing)"
    case "$status" in
      healthy) log "'$svc' is healthy."; return 0 ;;
      unhealthy) die "Service '$svc' is unhealthy. Check 'docker compose logs $svc'." ;;
    esac
    sleep 1
  done
  die "Timed out waiting for '$svc' to become healthy."
}

ensure_daemon

log "Starting stack (redis, postgres)..."
docker compose up -d

wait_healthy redis
wait_healthy postgres

log "Stack is up:"
docker compose ps
printf '\n  Redis    -> localhost:6379\n  Postgres -> postgres://postgres:postgres@localhost:5432/polling\n'
