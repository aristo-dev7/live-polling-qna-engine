-- Schema for the live polling & Q&A engine.
-- Vote/upvote counters live in Redis on the hot path; PostgreSQL receives
-- periodically flushed totals via INSERT ... ON CONFLICT DO UPDATE.
--
-- IDs are TEXT because the websocket hot path accepts opaque client-supplied
-- identifiers (room, poll, option and question IDs) that are not UUIDs.
-- The flusher creates the parent rooms/polls rows before upserting counters.

CREATE TABLE IF NOT EXISTS rooms (
    id         TEXT PRIMARY KEY,
    title      TEXT NOT NULL DEFAULT '',
    created_at TIMESTAMPTZ NOT NULL DEFAULT now()
);

CREATE TABLE IF NOT EXISTS polls (
    id         TEXT PRIMARY KEY,
    room_id    TEXT NOT NULL REFERENCES rooms (id) ON DELETE CASCADE,
    question   TEXT NOT NULL DEFAULT '',
    closed     BOOLEAN NOT NULL DEFAULT FALSE,
    created_at TIMESTAMPTZ NOT NULL DEFAULT now()
);

CREATE INDEX IF NOT EXISTS polls_room_id_idx ON polls (room_id);

-- position is a display hint owned by the control plane; the vote hot path
-- only knows option IDs, so no uniqueness is enforced on it here.
CREATE TABLE IF NOT EXISTS poll_options (
    id       TEXT PRIMARY KEY,
    poll_id  TEXT NOT NULL REFERENCES polls (id) ON DELETE CASCADE,
    position INTEGER NOT NULL DEFAULT 0,
    label    TEXT NOT NULL DEFAULT '',
    votes    BIGINT NOT NULL DEFAULT 0,
    CONSTRAINT poll_options_votes_non_negative CHECK (votes >= 0)
);

CREATE INDEX IF NOT EXISTS poll_options_poll_id_idx ON poll_options (poll_id);

CREATE TABLE IF NOT EXISTS questions (
    id         TEXT PRIMARY KEY,
    room_id    TEXT NOT NULL REFERENCES rooms (id) ON DELETE CASCADE,
    body       TEXT NOT NULL DEFAULT '',
    author     TEXT NOT NULL DEFAULT 'anonymous',
    upvotes    BIGINT NOT NULL DEFAULT 0,
    created_at TIMESTAMPTZ NOT NULL DEFAULT now(),
    CONSTRAINT questions_upvotes_non_negative CHECK (upvotes >= 0)
);

CREATE INDEX IF NOT EXISTS questions_room_id_idx ON questions (room_id);
CREATE INDEX IF NOT EXISTS questions_room_upvotes_idx ON questions (room_id, upvotes DESC);
