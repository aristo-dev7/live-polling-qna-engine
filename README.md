# Live Polling & Q&A Engine

A high-throughput, real-time polling and Q&A platform built around a **Redis-first hot write path** with **asynchronous write-behind persistence** to PostgreSQL.

Votes and question upvotes never touch PostgreSQL synchronously. They increment Redis counters and mark IDs dirty; a background flusher batches those counters into PostgreSQL, while a throttled fan-out publishes coalesced deltas to every connected client over WebSockets.

```
Browser ──WebSocket vote/upvote──▶ Go WS hub ──HINCRBY + SADD dirty──▶ Redis
   ▲                                    │                                  │
   │                                    ▼                                  │
   └──── delta broadcasts ◀── Fan-out (100 ms) ◀── PUBLISH/SUBSCRIBE ───────┘
                                                                             │
                            Flusher (2 s) ──claim dirty IDs──▶ Redis         │
                                    └──UPSERT──▶ PostgreSQL ◀────────────────┘
Browser ──REST create/state/CSV──▶ Go REST API ──▶ PostgreSQL + live Redis counters
```

## Features

- **Real-time vote & upvote streaming** over WebSockets with 100 ms coalescing.
- **Zero synchronous Postgres writes** on the hot path — Redis absorbs bursts.
- **Throttled fan-out** via Redis Pub/Sub, safe for multiple server instances.
- **Async write-behind flusher** with atomic claims, crash recovery, and idempotent `GREATEST(...)` upserts.
- **Slow-client protection** — overflowing send buffers disconnect the client so it reconnects and resyncs instead of silently drifting.
- **REST control plane** to create rooms, polls, and questions, fetch merged state, and export CSV.
- **React + TypeScript + Zustand frontend** with WebSocket auto-reconnect, live vote bars, upvote-sorted Q&A, and CSV download.
- **Graceful shutdown** that flushes pending deltas and persists committed counters.

## Tech Stack

| Layer | Technology |
|---|---|
| Backend | Go 1.22, `net/http`, Gorilla WebSocket |
| Datastores | Redis 7 (counters, dirty sets, Pub/Sub), PostgreSQL 16 |
| Backend libs | `go-redis/v9`, `pgx/v5` |
| Frontend | React 18, TypeScript, Vite 5, Zustand 4 |
| Infra | Docker Compose |
| Tests | Go `testing` + `miniredis` |

## Project Structure

```
.
├── backend/
│   ├── cmd/server/            # entrypoint
│   ├── internal/
│   │   ├── api/               # REST control plane
│   │   ├── config/            # env loading + validation
│   │   ├── fanout/            # 100 ms delta coalescing + Pub/Sub
│   │   ├── flusher/           # 2 s write-behind persistence
│   │   ├── hub/               # WebSocket registry + hot write path
│   │   ├── keys/              # Redis key/channel names
│   │   ├── server/            # HTTP wiring + graceful shutdown
│   │   └── store/             # Postgres pool + Redis client
│   ├── migrations/001_init.sql
│   └── go.mod
├── frontend/
│   ├── src/
│   │   ├── components/        # Landing, RoomView, PollCard, QaPanel, NewPollForm
│   │   ├── api.ts             # REST client
│   │   ├── store.ts           # Zustand store + WebSocket lifecycle
│   │   ├── types.ts
│   │   └── main.tsx
│   ├── vite.config.ts         # /api + /ws dev proxy
│   └── package.json
├── scripts/                   # docker-up/down/status, redis, backend helpers
├── docker-compose.yml
├── .env.example
└── docs/ARCHITECTURE.md       # deep design document
```

## Quick Start

### Prerequisites

- Docker + Docker Compose
- Go 1.22+
- Node.js 18+ and npm

### 1. Start Redis + PostgreSQL

```bash
./scripts/docker-up.sh      # starts the daemon if needed, waits for health
./scripts/docker-status.sh  # verify both services
```

Or manually:

```bash
docker compose up -d
```

### 2. Run the backend

```bash
./scripts/backend.sh        # loads .env, runs on :8080
```

Defaults work without a `.env` file. To customize, copy the example:

```bash
cp .env.example .env
```

### 3. Run the frontend

```bash
cd frontend
npm install
npm run dev                 # http://localhost:5173
```

Vite proxies `/api` and `/ws` to `localhost:8080`, so the browser talks to one origin.

### 4. Try it

1. Open <http://localhost:5173>.
2. Create a room, then create a poll and a question.
3. Vote and upvote — bars and counts update live.
4. Click **Download CSV** to export results.

## Configuration

All settings are environment variables (see `.env.example`).

| Variable | Default | Description |
|---|---|---|
| `PORT` | `8080` | HTTP listen port |
| `HTTP_ADDR` | — | Full listen address; overrides `PORT` |
| `REDIS_ADDR` | `localhost:6379` | Redis host:port |
| `REDIS_PASSWORD` | — | Optional Redis password |
| `REDIS_DB` | `0` | Redis logical database |
| `DATABASE_URL` | `postgres://postgres:postgres@localhost:5432/polling?sslmode=disable` | PostgreSQL DSN |
| `BATCH_INTERVAL_MS` | `100` | Fan-out coalescing window |
| `FLUSH_INTERVAL_MS` | `2000` | Write-behind flush period |
| `SHUTDOWN_TIMEOUT_MS` | `10000` | Graceful HTTP shutdown budget |

## REST API

Base URL: `http://localhost:8080`

### Create a room

```bash
curl -s -X POST localhost:8080/api/rooms \
  -H 'content-type: application/json' \
  -d '{"title":"Town Hall"}'
# 201 {"id":"room-1a2b...","title":"Town Hall"}
```

Optional `id` may be supplied to choose the room identifier.

### Create a poll

```bash
curl -s -X POST localhost:8080/api/rooms/<roomId>/polls \
  -H 'content-type: application/json' \
  -d '{"question":"Best color?","options":[{"label":"Red"},{"label":"Blue"},{"label":"Green"}]}'
# 201 {"id":"poll-...","question":"Best color?","closed":false,"options":[...]}
```

Option IDs are generated when omitted; `position` is assigned by order.

### Create a question

```bash
curl -s -X POST localhost:8080/api/rooms/<roomId>/questions \
  -H 'content-type: application/json' \
  -d '{"body":"Will this scale?","author":"Anish"}'
# 201 {"id":"q-...","body":"Will this scale?","author":"Anish","upvotes":0}
```

### Get room state

```bash
curl -s localhost:8080/api/rooms/<roomId>/state
```

Returns room metadata, polls with options, and questions, with live Redis counters overlaid on the last persisted Postgres totals.

### Export CSV

```bash
curl -o room.csv localhost:8080/api/rooms/<roomId>/export.csv
```

Columns: `kind, room_id, room_title, poll_id, poll_question, option_id, option_label, votes, question_id, question_body, author, upvotes`.

### Errors

| Status | Meaning |
|---|---|
| `400` | Invalid JSON or missing/invalid fields |
| `404` | Room (or referenced parent) not found |
| `409` | Duplicate room / poll / option ID |
| `503` | Datastores not configured |

## WebSocket Protocol

Connect to `ws://localhost:8080/ws/<roomId>`.

**Client → server**

```json
{"type":"vote","poll_id":"poll-...","option_id":"opt-..."}
{"type":"upvote_question","question_id":"q-..."}
```

Aliases accepted: `{"type":"upvote","id":"q-..."}`, `{"type":"vote","id":"poll-...","option":"opt-..."}`.

**Server → client** (coalesced batch, every ~100 ms)

```json
{
  "type": "delta",
  "room_id": "room-...",
  "polls": { "poll-...": { "opt-...": 2, "opt-...": 1 } },
  "questions": { "q-...": 1 },
  "ts": 1796448775140,
  "origin": "3c980a25c8929dd0"
}
```

Deltas carry **increments**, not absolute totals. Clients apply them to their local state and refetch `/state` after a reconnect to resync.

## How It Works

1. **Hot write path** — a vote executes an atomic Redis `MULTI` (`HINCRBY` counter, record poll→room mapping, `SADD` dirty set). No Postgres call.
2. **Fan-out (100 ms)** — pending in-memory deltas are coalesced per room, published to `room:<id>:delta`, and broadcast locally. Remote instances receive the same batch via `PSUBSCRIBE room:*:delta` and ignore their own `origin`.
3. **Write-behind (2 s)** — the flusher atomically claims dirty IDs (`SMEMBERS` + `RENAME` to an inflight key), reads absolute counters, upserts parent rows and counters into Postgres with `GREATEST(existing, incoming)`, then clears the inflight set.
4. **Read path** — `GET /state` reads metadata from Postgres and overlays live Redis counters (max of the two).

See [`docs/ARCHITECTURE.md`](docs/ARCHITECTURE.md) for the full design, guarantees, and failure handling.

## Testing

```bash
cd backend
go test -race ./...
go vet ./...

cd ../frontend
npm run build
```

Unit tests cover config validation, the WebSocket hot path, delta coalescing, and flusher claim/recovery/upsert behavior using `miniredis` and a fake SQL execer.

## Scripts

| Script | Purpose |
|---|---|
| `scripts/docker-up.sh` | Start Docker daemon if needed, bring up Redis + Postgres, wait for health |
| `scripts/docker-down.sh` | Stop the stack (`-v` also deletes volumes) |
| `scripts/docker-status.sh` | Container health + Redis `PING` + `pg_isready` |
| `scripts/redis.sh` | `redis-cli` wrapper inside the container |
| `scripts/backend.sh` | Run the Go server with `.env` loaded |

## Known Limitations

- No authentication or authorization.
- No per-user vote deduplication or rate limiting.
- `poll_options.id` is a global primary key, so client-supplied option IDs must be globally unique.
- `polls.closed` is surfaced to clients but not enforced server-side on the hot path.
- Redis is a single instance in the provided Compose stack (no cluster/Sentinel).
- The `api` package has no unit tests yet (verified via live end-to-end checks).

## License

No license has been specified yet. Add one before publishing if you intend to open-source the project.
