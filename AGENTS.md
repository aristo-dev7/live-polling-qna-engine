# Project Rules: High-Throughput Live Audience Polling & Q&A Engine
- Stack: Go 1.22+, Gorilla WebSocket (or coder/websocket), go-redis/v9, pgx/v5 (PostgreSQL), React + TypeScript + Vite + Zustand, Docker Compose.
- Core Architecture:
  1. `docker-compose.yml`: Redis 7 (`6379`) + PostgreSQL 16 (`5432`) auto-applying `backend/migrations/001_init.sql`.
  2. Hot Write Path: Incoming WebSocket `vote` / `upvote_question` messages execute atomic Redis `HINCRBY` + `SADD dirty:polls` (zero synchronous Postgres writes).
  3. Throttled Fan-Out (`100ms` ticker): Coalesces dirty poll/question deltas, publishes to Redis `Pub/Sub` (`room:{id}:delta`), and broadcasts batched JSON state updates to room WebSocket clients via non-blocking per-client send channels.
  4. Async Write-Behind Flusher (`2s` ticker): Reads dirty counters from Redis and executes batched PostgreSQL `INSERT ... ON CONFLICT DO UPDATE` upserts.
  5. REST & CSV Export: `POST /api/rooms`, `POST /api/rooms/:id/polls`, `GET /api/rooms/:id/state`, `GET /api/rooms/:id/export.csv`, and `GET /ws/:roomId`.
  6. Frontend (`frontend/`): React + TypeScript + Zustand store handling WebSocket auto-reconnect, live vote bar charts, Q&A upvote sorting, and CSV download button.
- Token-Saving Rules: Keep responses concise. Batch file edits. Never read `node_modules/` or `dist/`. Verify Go builds with `go test ./...` and frontend with `npm run build`.
