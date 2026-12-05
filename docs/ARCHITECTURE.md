# Technical Architecture

This document explains how the live polling engine is built, why it is built that way, and what guarantees it provides. It is meant to be read alongside the source under `backend/internal/`.

## 1. Goals and non-goals

### Goals

- **Absorb high write throughput.** A live audience may cast thousands of votes per second during a burst. The system must accept them without synchronous database round-trips.
- **Deliver low-latency updates.** Every connected client should see vote and upvote changes within roughly the fan-out interval (~100 ms).
- **Never lose a committed vote.** Once Redis acknowledges a vote, it must eventually reach PostgreSQL, including across process restarts.
- **Keep clients consistent.** A reconnecting client must be able to resynchronise with a full snapshot instead of relying on missed deltas.

### Non-goals

- Authentication, authorization, and per-user vote deduplication.
- Exactly-once delivery to browsers (deltas are best-effort; snapshots repair drift).
- Multi-region or strongly consistent reads.
- Horizontal sharding of a single room across servers.

## 2. System context

```mermaid
flowchart LR
  subgraph Browser
    UI[React + Zustand]
  end

  subgraph GoBackend[Go backend]
    WS[WS Hub<br/>hot write path]
    API[REST API]
    FAN[Fan-out<br/>100 ms ticker]
    FLU[Flusher<br/>2 s ticker]
  end

  REDIS[(Redis 7)]
  PG[(PostgreSQL 16)]

  UI -->|WebSocket vote / upvote| WS
  WS -->|HINCRBY + SADD dirty| REDIS
  FAN -->|swap pending, PUBLISH delta| REDIS
  FAN -->|broadcast| WS
  WS -->|delta frames| UI
  FLU -->|claim dirty, read counters| REDIS
  FLU -->|batched UPSERT| PG
  UI -->|REST create / state / CSV| API
  API -->|metadata| PG
  API -->|live counters overlay| REDIS
  REDIS -->|PSUBSCRIBE room:*:delta| FAN
```

### Components

| Component | Package | Responsibility |
|---|---|---|
| HTTP server | `internal/server` | Route wiring, health check, graceful shutdown |
| WebSocket hub | `internal/hub` | Connection registry, read/write pumps, hot write path |
| Fan-out | `internal/fanout` | Coalesce deltas, publish to Pub/Sub, broadcast locally |
| Flusher | `internal/flusher` | Claim dirty IDs, persist counters to PostgreSQL |
| REST API | `internal/api` | Create rooms/polls/questions, merged state, CSV export |
| Store | `internal/store` | PostgreSQL pool + Redis client lifecycle |
| Config | `internal/config` | Environment parsing and validation |
| Keys | `internal/keys` | Canonical Redis key and channel names |

## 3. Data model

### PostgreSQL schema (`backend/migrations/001_init.sql`)

All identifiers are `TEXT` because the hot path accepts opaque, client-supplied IDs that are not UUIDs.

```sql
rooms(id TEXT PK, title TEXT, created_at TIMESTAMPTZ)
polls(id TEXT PK, room_id TEXT FK→rooms, question TEXT, closed BOOL, created_at TIMESTAMPTZ)
poll_options(id TEXT PK, poll_id TEXT FK→polls, position INT, label TEXT, votes BIGINT)
questions(id TEXT PK, room_id TEXT FK→rooms, body TEXT, author TEXT, upvotes BIGINT, created_at TIMESTAMPTZ)
```

Indexes: `polls(room_id)`, `poll_options(poll_id)`, `questions(room_id)`, `questions(room_id, upvotes DESC)`.

`votes` and `upvotes` are non-negative by check constraint. PostgreSQL stores the **persisted total**, updated in batches.

### Redis keys (`backend/internal/keys`)

| Key | Type | Written by | Purpose |
|---|---|---|---|
| `poll:{pollID}:counts` | hash | hot path (`HINCRBY`) | Live option ID → vote total |
| `poll:{pollID}:room` | string | hot path (`SET`) | Poll → room mapping so the flusher can create parent rows |
| `room:{roomID}:upvotes` | hash | hot path (`HINCRBY`) | Live question ID → upvote total |
| `question:{qID}:room` | string | hot path (`SET`) | Question → room mapping |
| `dirty:polls` | set | hot path (`SADD`) | Poll IDs with unflushed votes |
| `dirty:questions` | set | hot path (`SADD`) | Question IDs with unflushed upvotes |
| `dirty:polls:inflight:{origin}` | set | flusher (`RENAME`) | IDs currently being flushed by one instance |
| `dirty:questions:inflight:{origin}` | set | flusher (`RENAME`) | Same, for questions |
| `room:{roomID}:delta` | Pub/Sub channel | fan-out (`PUBLISH`) | Coalesced delta batch for a room |

`keys.RoomState` and `keys.RoomPresence` are reserved names and currently unused.

Redis is the **source of truth for live totals**; PostgreSQL is the durable, eventually consistent copy.

## 4. Write path (hot path)

```mermaid
sequenceDiagram
  participant C as Client
  participant H as WS Hub
  participant R as Redis
  participant F as Fan-out
  participant DB as PostgreSQL (Flusher)

  C->>H: {"type":"vote","poll_id":"p","option_id":"o"}
  H->>H: validate IDs
  H->>R: MULTI HINCRBY poll:p:counts o 1
  H->>R: SET poll:p:room <room>
  H->>R: SADD dirty:polls p
  R-->>H: EXEC ok
  H->>F: RecordVote(room,p,o)  (in-memory only)
  Note over F: accumulates until next 100 ms tick
  F->>R: PUBLISH room:<room>:delta {polls:{p:{o:1}}}
  F->>H: Broadcast(delta)
  H-->>C: delta frame
  Note over DB: every 2 s
  DB->>R: claim dirty:polls
  DB->>R: HGETALL poll:p:counts
  DB->>DB: UPSERT rooms, polls, poll_options
```

### Steps

1. The read pump reads one frame (max 8 KiB) and calls `HandleMessage`.
2. The message is parsed and dispatched by type. IDs are validated: non-empty, ≤256 bytes, no whitespace or control characters.
3. `HandleVote` runs a Redis `TxPipeline` (MULTI/EXEC) with three operations:
   - `HINCRBY poll:{pollID}:counts {optionID} 1`
   - `SET poll:{pollID}:room {roomID}`
   - `SADD dirty:polls {pollID}`
4. On success, `RecordVote` appends to the in-memory fan-out accumulator and returns. **No PostgreSQL call occurs.**
5. `HandleUpvote` does the analogous `HINCRBY room:{roomID}:upvotes`, `SET question:{id}:room`, `SADD dirty:questions`.

### Why a transaction

The counter increment, the room mapping, and the dirty marker must be observed together. If the process crashed between them, a vote could be counted but never flushed (or flushed without a room mapping). `MULTI/EXEC` makes the group atomic from the flusher's point of view.

### Why an in-memory accumulator

The fan-out `RecordVote` only takes a mutex and mutates a map. It cannot block on Redis or the network, so a slow subscriber can never stall a WebSocket read pump.

## 5. Fan-out path

`internal/fanout` runs one ticker (default 100 ms) and one Pub/Sub subscription.

### Coalescing

`pending` is a `map[roomID]*pendingDelta` guarded by a mutex. On each tick, `flush` swaps the entire map out under the lock, then processes each room's batch outside the lock:

- `Delta` shape: `{type:"delta", room_id, polls:{pollID:{optionID:increment}}, questions:{questionID:increment}, ts, origin}`.
- The batch is JSON-marshalled and published to `room:{roomID}:delta`.
- After a successful publish, the batch is broadcast to **local** clients of that room.

### Multi-instance correctness

Every instance subscribes to `PSUBSCRIBE room:*:delta`. A batch published by another instance is broadcast to local clients by the subscriber. Batches from the publishing instance are skipped by comparing `origin` (a random per-process ID), so local clients receive exactly one copy.

### Publish failure handling

If `PUBLISH` fails, the batch is **requeued** into `pending` and the local broadcast is skipped. This avoids double-counting on the next successful attempt. The pending map is bounded (`maxPendingRooms = 1024`) so a long Redis outage cannot grow memory without limit; beyond the bound the delta is dropped with an error log.

### Startup readiness

`Fanout.WaitReady` blocks until the Pub/Sub subscription is established. `Server.Run` waits up to 5 seconds for it before calling `ListenAndServe`, so deltas from other instances are not missed during startup.

## 6. Write-behind persistence (flusher)

`internal/flusher` runs on a ticker (default 2 s) and performs a final flush on shutdown.

### Atomic claim

```lua
local members = redis.call('SMEMBERS', KEYS[1])
if #members == 0 then return {} end
redis.call('RENAME', KEYS[1], KEYS[2])
return members
```

`KEYS[1]` is the live dirty set; `KEYS[2]` is `dirty:...:inflight:{origin}`. `RENAME` atomically moves the set, so votes arriving during the flush land in a fresh dirty set and are picked up next pass. They are never lost.

### Flush pipeline (polls)

1. Claim poll IDs.
2. Read counters in a pipeline: `HGETALL poll:{id}:counts`, `EXISTS poll:{id}:counts`, `GET poll:{id}:room`.
3. If any poll has no counter hash or no room mapping, restore the claimed IDs to the dirty set and surface an error. The IDs stay dirty and are retried, rather than silently dropped.
4. Upsert parent `rooms` rows (`ON CONFLICT DO NOTHING`).
5. Upsert `polls` parent rows (`ON CONFLICT DO NOTHING`).
6. Upsert `poll_options` in chunks of ≤500 rows:
   ```sql
   INSERT INTO poll_options (id, poll_id, position, label, votes) VALUES ...
   ON CONFLICT (id) DO UPDATE
     SET votes = GREATEST(poll_options.votes, EXCLUDED.votes)
   ```
7. On success, delete the inflight set. On failure, merge the IDs back into the dirty set and delete the inflight set.

Questions follow the same pattern, upserting `rooms` then `questions`.

### Why `GREATEST`

Redis counters are absolute totals. If Redis is reset or evicted, its counter can be lower than what PostgreSQL already stored. `GREATEST(existing, incoming)` makes the upsert **monotonic** and idempotent: replaying a batch, or flushing a stale counter, can never roll back persisted votes.

### Crash recovery

If an instance crashes between `RENAME` and clearing the inflight set, IDs are stranded in `dirty:...:inflight:{origin}`. Before every claim, `recoverInflight` `SCAN`s **all** `dirty:...:inflight:*` keys, merges their members back into the live dirty set, and deletes them. Re-upserting is harmless thanks to `GREATEST`.

## 7. Read path (REST state)

`GET /api/rooms/{roomId}/state` is assembled as follows:

1. Load the room row (404 if absent).
2. Load polls and options with a `LEFT JOIN`, grouping options per poll.
3. Load questions ordered by upvotes.
4. Overlay live Redis counters:
   - `HGETALL poll:{pollID}:counts` per poll.
   - `HGETALL room:{roomID}:upvotes`.
   - For each known option/question, take `max(Postgres, Redis)`.
   - Redis-only entries (not yet flushed, or created outside the control plane) are appended with empty labels/bodies.
5. Sort questions by upvotes descending.

This gives the freshest possible view without writing to PostgreSQL on read.

`GET /api/rooms/{roomId}/export.csv` reuses the same merged snapshot and emits one row per option and one row per question.

## 8. WebSocket connection lifecycle

- `GET /ws/{roomId}` upgrades the connection (Gorilla same-origin check; non-browser clients without `Origin` pass).
- Each client has a buffered `send` channel (capacity 128) and two pumps:
  - **Read pump** — reads frames, enforces the read limit and pong deadline, dispatches messages.
  - **Write pump** — the only goroutine that writes; serialises frames and sends pings every 54 s (pong deadline 60 s).
- `Hub.Broadcast` sends while holding the read lock; channel close happens under the write lock. This pairing makes send-vs-close mutually exclusive, so neither can panic.
- If a client's buffer is full, it is counted as **dropped**, disconnected, and expected to reconnect and resync from `/state`. This is preferred over silent drift.
- On shutdown, the hub closes every connection so both pumps exit.

## 9. REST control plane

`internal/api` handles:

| Route | Notes |
|---|---|
| `POST /api/rooms` | Insert room; optional client-supplied ID; 409 on duplicate |
| `POST /api/rooms/{roomId}/polls` | Insert poll + options in one transaction; 404 if room missing; 409 on duplicate ID |
| `POST /api/rooms/{roomId}/questions` | Insert question; 404 if room missing |
| `GET /api/rooms/{roomId}/state` | Merged Postgres + Redis snapshot |
| `GET /api/rooms/{roomId}/export.csv` | CSV export of the same snapshot |

Validation: JSON body capped at 1 MiB, unknown fields rejected, IDs validated with the same rules as the hot path. PostgreSQL error codes are mapped: `23505` → 409, `23503` → 404. Requests are bounded by a 5 s timeout. A nil store returns 503.

The flusher may create placeholder `rooms`/`polls` rows (empty title/question) if votes arrive before the control plane creates them. `ON CONFLICT DO NOTHING` means the control plane's richer metadata is never overwritten by the flusher.

## 10. Frontend architecture

`frontend/src` is a single-page React app.

### Store (`store.ts`)

- One Zustand store holds `room`, `polls`, `questions`, `status`, `loading`, and `error`.
- A module-level `WebSocket` is owned by the store.
- **Auto-reconnect**: on close, retries with exponential backoff `500 ms * 2^n`, capped at 8 s.
- **Resync**: on every `open` (including reconnects), the store calls `refresh()` to fetch `/state`, because deltas are increments and missed frames would otherwise cause drift.
- **Delta merge**: `applyDelta` adds increments to matching options/questions and re-sorts questions by upvotes.
- Actions cover create room, join/leave room, vote, upvote, create poll, create question, and CSV download.

### Components

| Component | Role |
|---|---|
| `Landing` | Create a room or join by ID |
| `RoomView` | Header, connection badge, CSV button, layout |
| `PollCard` | Live vote bars with counts and percentages; click to vote |
| `QaPanel` | Ask form, upvote-sorted question list |
| `NewPollForm` | Dynamic option editor, creates a poll via REST |

### Dev proxy

`vite.config.ts` proxies `/api` → `http://localhost:8080` and `/ws` → `ws://localhost:8080` with `changeOrigin: false`, so the browser's `Origin` matches the backend `Host` and Gorilla's same-origin check passes.

## 11. Concurrency and consistency

| Concern | Mechanism |
|---|---|
| Counter + dirty marker atomicity | Redis `MULTI/EXEC` |
| Delta coalescing safety | Mutex around the pending map; swap-out before processing |
| Broadcast vs. disconnect races | `RWMutex`; send channel closed only under the write lock |
| Gorilla reader/writer contract | Exactly one read pump and one write pump per connection |
| Concurrent flushes | `flushMu` serialises `Flush` |
| Claim exclusivity | Lua `SMEMBERS` + `RENAME` |
| Persistence idempotency | `GREATEST(existing, incoming)` upserts |
| Cross-instance fan-out | Pub/Sub with `origin` echo suppression |

**Consistency model:** Redis is authoritative for live totals; PostgreSQL is eventually consistent, converging within one flush interval. Reads merge both and take the maximum. Delivery of deltas is at-most-once per client; correctness is restored by snapshot resync.

## 12. Failure modes and recovery

| Failure | Behavior |
|---|---|
| Redis `PUBLISH` fails | Batch requeued, local broadcast skipped, retried next tick |
| Fan-out pending map grows unbounded | Capped at 1024 rooms; excess dropped with an error log |
| PostgreSQL upsert fails | Claimed IDs restored to the dirty set, retried next tick |
| Flusher crashes mid-flush | Inflight sets recovered by `SCAN` on the next claim |
| Counter hash or room mapping missing | IDs stay dirty and an error is surfaced (no silent drop) |
| Slow WebSocket client | Buffer overflow → disconnect → reconnect + snapshot resync |
| Pub/Sub not ready at startup | `WaitReady` blocks up to 5 s, then serves with a warning |
| Shutdown | Fan-out flushes its final batch; flusher performs a final DB flush; WS clients closed |

## 13. Configuration and tuning

| Variable | Default | Effect |
|---|---|---|
| `BATCH_INTERVAL_MS` | `100` | Lower = snappier UI, more Pub/Sub messages |
| `FLUSH_INTERVAL_MS` | `2000` | Lower = fresher Postgres, more DB load |
| `SHUTDOWN_TIMEOUT_MS` | `10000` | HTTP graceful shutdown budget |

Internal constants worth knowing:

- `sendBuffer = 128` per client (fan-out burst tolerance).
- `maxRowsPerStatement = 500` (Postgres parameter-limit safety).
- `maxMessageSize = 8 KiB` inbound WebSocket frames.
- `pongWait = 60 s`, `pingPeriod = 54 s`, `writeWait = 10 s`.
- `redisTimeout = 5 s` per hot-path write.
- `runFlushTimeout = 15 s` per flush.

## 14. Scaling considerations

- **Multiple backend instances** are supported: each has a unique `origin`, subscribes to all room channels, and uses per-origin inflight keys that every instance recovers. PostgreSQL upserts are idempotent.
- **Redis** is a single instance in the provided Compose file. For production, use managed Redis or Sentinel/Cluster; Pub/Sub and the Lua claim script must remain supported.
- **PostgreSQL** absorbs batched upserts every flush interval; batch size is capped per statement.
- **Per-room write throughput** is bounded by one Redis shard. Sharding by room is a natural next step if a single room exceeds capacity.

## 15. Known limitations and future work

- Add authentication/authorization and per-user vote deduplication.
- Enforce `polls.closed` server-side on the hot path (currently client-side only).
- Add unit tests for `internal/api` (currently covered by live end-to-end checks).
- Make `poll_options` keyed by `(poll_id, id)` if per-poll option IDs are desired; today `id` is globally unique.
- Add Redis persistence/cluster configuration guidance for production.
- Consider server-sent snapshots on WebSocket connect to remove the extra `/state` round-trip.
- Add structured metrics (votes/s, flush latency, dropped clients) and tracing.

## 16. Glossary

| Term | Meaning |
|---|---|
| **Hot path** | The synchronous vote/upvote handling path, which only touches Redis |
| **Dirty set** | Redis set of IDs with unflushed counter changes |
| **Fan-out** | Coalescing deltas and broadcasting them to clients |
| **Write-behind** | Asynchronously persisting Redis counters to PostgreSQL |
| **Inflight set** | IDs claimed by one flusher instance during a flush |
| **Delta** | A batch of increments sent to clients |
| **Origin** | Random per-process ID used to suppress Pub/Sub echo |
| **Resync** | Refetching `/state` after reconnect to repair missed deltas |
