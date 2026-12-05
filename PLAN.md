# Plan — REST control plane + frontend

## REST API (`backend/internal/api`)
1. `POST /api/rooms` — create a room (`{id?, title}`), returns 201 room.
2. `POST /api/rooms/{roomId}/polls` — create a poll with options in one transaction.
3. `POST /api/rooms/{roomId}/questions` — create a question (needed for a usable Q&A UI).
4. `GET /api/rooms/{roomId}/state` — merge PostgreSQL metadata with live Redis counters.
5. `GET /api/rooms/{roomId}/export.csv` — CSV of option votes + question upvotes.
6. Wire routes into `internal/server`; guard nil store with 503; map unique/FK violations to 409/404.
7. Verify with `gofmt`, `go vet`, `go test -race ./...`, then live curl checks.

## Frontend (`frontend/`, Vite + React + TS + Zustand)
1. Scaffold Vite project, TS configs, dev proxy for `/api` and `/ws`.
2. Types + REST client (`api.ts`).
3. Zustand store: room state, WS auto-reconnect with backoff, delta merge, vote/upvote, create poll/question, CSV export.
4. UI: landing (create/join room), room view, live vote bars, Q&A sorted by upvotes, new-poll/new-question forms, CSV button, connection badge.
5. Verify with `npm install` and `npm run build`.

## End-to-end
1. `./scripts/docker-up.sh` and run backend.
2. Create room/poll/question via REST, vote/upvote over WS, confirm state + CSV.
3. Build frontend; confirm it serves.
