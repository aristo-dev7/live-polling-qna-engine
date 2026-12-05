// Package flusher implements the asynchronous write-behind persistence layer.
//
// The websocket hot path only mutates Redis counters and records the affected
// IDs in dirty sets. The flusher periodically claims those IDs, reads their
// absolute counters from Redis and upserts them into PostgreSQL in batches.
// Claims are atomic set moves, so votes recorded while a flush is in progress
// stay in the live dirty set for the next pass and are never lost.
package flusher

import (
	"context"
	"crypto/rand"
	"encoding/hex"
	"errors"
	"fmt"
	"log/slog"
	"sort"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/jackc/pgx/v5/pgconn"
	"github.com/redis/go-redis/v9"

	"livepolling/internal/keys"
)

const (
	// DefaultInterval is the persistence ticker period used when the
	// configured interval is not positive.
	DefaultInterval = 2 * time.Second
	// maxRowsPerStatement keeps one upsert well below PostgreSQL's parameter
	// limit while still batching aggressively.
	maxRowsPerStatement = 500
	// runFlushTimeout bounds one scheduled flush, including the final one.
	runFlushTimeout = 15 * time.Second
)

// ErrAlreadyRunning is returned when Run is called twice on one Flusher.
var ErrAlreadyRunning = errors.New("flusher: already running")

// ErrUnavailable is returned when the flusher has no database or Redis client.
var ErrUnavailable = errors.New("flusher: database or redis is not configured")

// Execer is the subset of pgxpool.Pool used by the flusher. It is an interface
// so the persistence logic can be tested without a live PostgreSQL server.
type Execer interface {
	Exec(ctx context.Context, sql string, args ...any) (pgconn.CommandTag, error)
}

// Flusher periodically persists Redis counters to PostgreSQL.
type Flusher struct {
	db       Execer
	rdb      redis.Cmdable
	interval time.Duration
	origin   string
	logger   *slog.Logger

	flushMu sync.Mutex
	mu      sync.Mutex
	running bool
}

// New builds a write-behind flusher. interval falls back to DefaultInterval
// when it is not positive.
func New(db Execer, rdb redis.Cmdable, interval time.Duration) *Flusher {
	if interval <= 0 {
		interval = DefaultInterval
	}
	return &Flusher{
		db:       db,
		rdb:      rdb,
		interval: interval,
		origin:   newOrigin(),
		logger:   slog.Default(),
	}
}

// Run starts the flush ticker and blocks until ctx is cancelled. A final flush
// runs on shutdown so committed counters are not left in Redis.
func (f *Flusher) Run(ctx context.Context) error {
	if f.db == nil || f.rdb == nil {
		return ErrUnavailable
	}

	f.mu.Lock()
	if f.running {
		f.mu.Unlock()
		return ErrAlreadyRunning
	}
	f.running = true
	f.mu.Unlock()

	defer func() {
		f.mu.Lock()
		f.running = false
		f.mu.Unlock()
	}()

	ticker := time.NewTicker(f.interval)
	defer ticker.Stop()

	for {
		select {
		case <-ctx.Done():
			flushCtx, cancel := context.WithTimeout(context.Background(), runFlushTimeout)
			err := f.Flush(flushCtx)
			cancel()
			return err
		case <-ticker.C:
			flushCtx, cancel := context.WithTimeout(ctx, runFlushTimeout)
			err := f.Flush(flushCtx)
			cancel()
			if err != nil && ctx.Err() == nil {
				f.logger.Warn("flusher: periodic flush", "err", err)
			}
		}
	}
}

// Flush claims every dirty ID and upserts its current Redis counter into
// PostgreSQL. Polls and questions are handled independently: a failure in one
// restores only that set and does not prevent the other from progressing.
func (f *Flusher) Flush(ctx context.Context) error {
	if f.db == nil || f.rdb == nil {
		return ErrUnavailable
	}

	f.flushMu.Lock()
	defer f.flushMu.Unlock()

	pollErr := f.flushPolls(ctx)
	questionErr := f.flushQuestions(ctx)
	return errors.Join(pollErr, questionErr)
}

// claimScript atomically snapshots the live dirty set and moves it to this
// instance's in-flight key. Votes that arrive after the move go into a fresh
// dirty set and are picked up by the next flush.
var claimScript = redis.NewScript(`
local members = redis.call('SMEMBERS', KEYS[1])
if #members == 0 then
  return {}
end
redis.call('RENAME', KEYS[1], KEYS[2])
return members
`)

func (f *Flusher) claim(ctx context.Context, dirtyKey string) ([]string, string, error) {
	inflightKey := dirtyKey + ":inflight:" + f.origin
	if err := f.recoverInflight(ctx, dirtyKey); err != nil {
		return nil, inflightKey, err
	}

	result, err := claimScript.Run(ctx, f.rdb, []string{dirtyKey, inflightKey}).Result()
	if err != nil {
		return nil, inflightKey, fmt.Errorf("flusher: claim %s: %w", dirtyKey, err)
	}
	return toStrings(result), inflightKey, nil
}

// recoverInflight merges IDs left behind by a claim that never completed. The
// scan covers every instance's in-flight key, not just this process's, so IDs
// claimed by a crashed or restarted flusher are not stranded forever.
// Re-upserting absolute counters is idempotent, so a duplicate is harmless and
// preferable to dropping a committed delta.
func (f *Flusher) recoverInflight(ctx context.Context, dirtyKey string) error {
	pattern := dirtyKey + ":inflight:*"
	var cursor uint64
	for {
		found, next, err := f.rdb.Scan(ctx, cursor, pattern, 100).Result()
		if err != nil {
			return fmt.Errorf("flusher: scan inflight %s: %w", dirtyKey, err)
		}
		for _, inflightKey := range found {
			if err := f.mergeInflight(ctx, dirtyKey, inflightKey); err != nil {
				return err
			}
		}
		cursor = next
		if cursor == 0 {
			return nil
		}
	}
}

func (f *Flusher) mergeInflight(ctx context.Context, dirtyKey, inflightKey string) error {
	members, err := f.rdb.SMembers(ctx, inflightKey).Result()
	if err != nil {
		return fmt.Errorf("flusher: read inflight %s: %w", inflightKey, err)
	}
	if len(members) > 0 {
		if err := f.rdb.SAdd(ctx, dirtyKey, stringArgs(members)...).Err(); err != nil {
			return fmt.Errorf("flusher: recover inflight %s: %w", inflightKey, err)
		}
	}
	if err := f.rdb.Del(ctx, inflightKey).Err(); err != nil {
		return fmt.Errorf("flusher: clear inflight %s: %w", inflightKey, err)
	}
	return nil
}

func (f *Flusher) release(ctx context.Context, dirtyKey, inflightKey string, members []string, success bool) error {
	if success {
		if err := f.rdb.Del(ctx, inflightKey).Err(); err != nil {
			return fmt.Errorf("flusher: clear inflight %s: %w", inflightKey, err)
		}
		return nil
	}

	if len(members) > 0 {
		if err := f.rdb.SAdd(ctx, dirtyKey, stringArgs(members)...).Err(); err != nil {
			return fmt.Errorf("flusher: restore %s: %w", dirtyKey, err)
		}
	}
	if err := f.rdb.Del(ctx, inflightKey).Err(); err != nil {
		return fmt.Errorf("flusher: clear inflight %s: %w", inflightKey, err)
	}
	return nil
}

func (f *Flusher) fail(ctx context.Context, dirtyKey, inflightKey string, members []string, cause error) error {
	if err := f.release(ctx, dirtyKey, inflightKey, members, false); err != nil {
		return errors.Join(cause, err)
	}
	return cause
}

type pollRow struct {
	pollID   string
	optionID string
	votes    int64
}

// pollParent links a poll to its room so the flusher can create the parent
// rows that poll_options references.
type pollParent struct {
	pollID string
	roomID string
}

func (f *Flusher) flushPolls(ctx context.Context) error {
	members, inflightKey, err := f.claim(ctx, keys.DirtyPolls)
	if err != nil {
		return err
	}
	if len(members) == 0 {
		return nil
	}

	rows, parents, missing, err := f.readPollRows(ctx, members)
	if err != nil {
		return f.fail(ctx, keys.DirtyPolls, inflightKey, members, err)
	}
	if len(missing) > 0 {
		// Keep these IDs dirty: their counter hash or room mapping is gone, and
		// writing nothing would drop the votes silently. Retrying surfaces it.
		return f.fail(ctx, keys.DirtyPolls, inflightKey, members,
			fmt.Errorf("flusher: no counter or room mapping for polls %s", strings.Join(missing, ",")))
	}
	if err := f.writePollParents(ctx, parents); err != nil {
		return f.fail(ctx, keys.DirtyPolls, inflightKey, members, err)
	}
	if len(rows) > 0 {
		if err := f.writePolls(ctx, rows); err != nil {
			return f.fail(ctx, keys.DirtyPolls, inflightKey, members, err)
		}
	}
	return f.release(ctx, keys.DirtyPolls, inflightKey, members, true)
}

func (f *Flusher) readPollRows(ctx context.Context, pollIDs []string) ([]pollRow, []pollParent, []string, error) {
	pipe := f.rdb.Pipeline()
	countCmds := make([]*redis.MapStringStringCmd, len(pollIDs))
	existsCmds := make([]*redis.IntCmd, len(pollIDs))
	roomCmds := make([]*redis.StringCmd, len(pollIDs))
	for i, pollID := range pollIDs {
		countCmds[i] = pipe.HGetAll(ctx, keys.PollCounts(pollID))
		existsCmds[i] = pipe.Exists(ctx, keys.PollCounts(pollID))
		roomCmds[i] = pipe.Get(ctx, keys.PollRoom(pollID))
	}
	if _, err := pipe.Exec(ctx); err != nil && !errors.Is(err, redis.Nil) {
		return nil, nil, nil, fmt.Errorf("flusher: read poll counts: %w", err)
	}

	var rows []pollRow
	var parents []pollParent
	var missing []string
	for i, pollID := range pollIDs {
		exists, err := existsCmds[i].Result()
		if err != nil {
			return nil, nil, nil, fmt.Errorf("flusher: check poll %s: %w", pollID, err)
		}
		roomID, err := roomCmds[i].Result()
		if errors.Is(err, redis.Nil) || exists == 0 {
			missing = append(missing, pollID)
			continue
		}
		if err != nil {
			return nil, nil, nil, fmt.Errorf("flusher: read poll room %s: %w", pollID, err)
		}
		counts, err := countCmds[i].Result()
		if err != nil {
			return nil, nil, nil, fmt.Errorf("flusher: read poll %s: %w", pollID, err)
		}
		parents = append(parents, pollParent{pollID: pollID, roomID: roomID})
		for optionID, raw := range counts {
			votes, err := strconv.ParseInt(raw, 10, 64)
			if err != nil {
				f.logger.Warn("flusher: skip invalid poll counter",
					"poll", pollID, "option", optionID, "value", raw, "err", err)
				continue
			}
			rows = append(rows, pollRow{pollID: pollID, optionID: optionID, votes: votes})
		}
	}

	sort.Slice(rows, func(i, j int) bool {
		if rows[i].pollID != rows[j].pollID {
			return rows[i].pollID < rows[j].pollID
		}
		return rows[i].optionID < rows[j].optionID
	})
	sort.Slice(parents, func(i, j int) bool { return parents[i].pollID < parents[j].pollID })
	return rows, parents, missing, nil
}

// writePollParents creates the rooms and polls rows that poll_options points
// at. Titles and question text are owned by the control plane, so existing
// rows are left untouched.
func (f *Flusher) writePollParents(ctx context.Context, parents []pollParent) error {
	if len(parents) == 0 {
		return nil
	}

	roomIDs := make([]string, 0, len(parents))
	seen := make(map[string]struct{}, len(parents))
	for _, parent := range parents {
		if _, ok := seen[parent.roomID]; ok {
			continue
		}
		seen[parent.roomID] = struct{}{}
		roomIDs = append(roomIDs, parent.roomID)
	}
	if err := f.upsertRooms(ctx, roomIDs); err != nil {
		return err
	}

	for start := 0; start < len(parents); start += maxRowsPerStatement {
		end := start + maxRowsPerStatement
		if end > len(parents) {
			end = len(parents)
		}
		chunk := parents[start:end]

		var query strings.Builder
		query.WriteString("INSERT INTO polls (id, room_id, question) VALUES ")
		args := make([]any, 0, len(chunk)*2)
		for i, parent := range chunk {
			if i > 0 {
				query.WriteString(", ")
			}
			query.WriteString("($")
			query.WriteString(strconv.Itoa(len(args) + 1))
			query.WriteString(", $")
			query.WriteString(strconv.Itoa(len(args) + 2))
			query.WriteString(", '')")
			args = append(args, parent.pollID, parent.roomID)
		}
		query.WriteString(" ON CONFLICT (id) DO NOTHING")

		if _, err := f.db.Exec(ctx, query.String(), args...); err != nil {
			return fmt.Errorf("flusher: upsert polls: %w", err)
		}
	}
	return nil
}

func (f *Flusher) upsertRooms(ctx context.Context, roomIDs []string) error {
	for start := 0; start < len(roomIDs); start += maxRowsPerStatement {
		end := start + maxRowsPerStatement
		if end > len(roomIDs) {
			end = len(roomIDs)
		}
		chunk := roomIDs[start:end]

		var query strings.Builder
		query.WriteString("INSERT INTO rooms (id, title) VALUES ")
		args := make([]any, 0, len(chunk))
		for i, roomID := range chunk {
			if i > 0 {
				query.WriteString(", ")
			}
			query.WriteString("($")
			query.WriteString(strconv.Itoa(len(args) + 1))
			query.WriteString(", '')")
			args = append(args, roomID)
		}
		query.WriteString(" ON CONFLICT (id) DO NOTHING")

		if _, err := f.db.Exec(ctx, query.String(), args...); err != nil {
			return fmt.Errorf("flusher: upsert rooms: %w", err)
		}
	}
	return nil
}

func (f *Flusher) writePolls(ctx context.Context, rows []pollRow) error {
	for start := 0; start < len(rows); start += maxRowsPerStatement {
		end := start + maxRowsPerStatement
		if end > len(rows) {
			end = len(rows)
		}
		chunk := rows[start:end]

		var query strings.Builder
		query.WriteString("INSERT INTO poll_options (id, poll_id, position, label, votes) VALUES ")
		args := make([]any, 0, len(chunk)*3)
		for i, row := range chunk {
			if i > 0 {
				query.WriteString(", ")
			}
			query.WriteString("($")
			query.WriteString(strconv.Itoa(len(args) + 1))
			query.WriteString(", $")
			query.WriteString(strconv.Itoa(len(args) + 2))
			query.WriteString(", 0, '', $")
			query.WriteString(strconv.Itoa(len(args) + 3))
			query.WriteString(")")
			args = append(args, row.optionID, row.pollID, row.votes)
		}
		// GREATEST keeps the stored total monotonic: a Redis counter that was
		// reset or evicted must never roll back votes that already reached
		// PostgreSQL.
		query.WriteString(" ON CONFLICT (id) DO UPDATE SET votes = GREATEST(poll_options.votes, EXCLUDED.votes)")

		if _, err := f.db.Exec(ctx, query.String(), args...); err != nil {
			return fmt.Errorf("flusher: upsert poll options: %w", err)
		}
	}
	return nil
}

type questionRow struct {
	questionID string
	roomID     string
	upvotes    int64
}

func (f *Flusher) flushQuestions(ctx context.Context) error {
	members, inflightKey, err := f.claim(ctx, keys.DirtyQuestions)
	if err != nil {
		return err
	}
	if len(members) == 0 {
		return nil
	}

	rows, missing, err := f.readQuestionRows(ctx, members)
	if err != nil {
		return f.fail(ctx, keys.DirtyQuestions, inflightKey, members, err)
	}
	if len(missing) > 0 {
		return f.fail(ctx, keys.DirtyQuestions, inflightKey, members,
			fmt.Errorf("flusher: no room mapping or counter for questions %s", strings.Join(missing, ",")))
	}
	if len(rows) > 0 {
		roomIDs := make([]string, 0, len(rows))
		seen := make(map[string]struct{}, len(rows))
		for _, row := range rows {
			if _, ok := seen[row.roomID]; ok {
				continue
			}
			seen[row.roomID] = struct{}{}
			roomIDs = append(roomIDs, row.roomID)
		}
		if err := f.upsertRooms(ctx, roomIDs); err != nil {
			return f.fail(ctx, keys.DirtyQuestions, inflightKey, members, err)
		}
		if err := f.writeQuestions(ctx, rows); err != nil {
			return f.fail(ctx, keys.DirtyQuestions, inflightKey, members, err)
		}
	}
	return f.release(ctx, keys.DirtyQuestions, inflightKey, members, true)
}

func (f *Flusher) readQuestionRows(ctx context.Context, questionIDs []string) ([]questionRow, []string, error) {
	rooms := make([]string, len(questionIDs))

	roomCmds := make([]*redis.StringCmd, len(questionIDs))
	pipe := f.rdb.Pipeline()
	for i, questionID := range questionIDs {
		roomCmds[i] = pipe.Get(ctx, keys.QuestionRoom(questionID))
	}
	if _, err := pipe.Exec(ctx); err != nil && !errors.Is(err, redis.Nil) {
		return nil, nil, fmt.Errorf("flusher: read question rooms: %w", err)
	}

	var missing []string
	for i, cmd := range roomCmds {
		roomID, err := cmd.Result()
		if errors.Is(err, redis.Nil) || roomID == "" {
			missing = append(missing, questionIDs[i])
			continue
		}
		if err != nil {
			return nil, nil, fmt.Errorf("flusher: read question room %s: %w", questionIDs[i], err)
		}
		rooms[i] = roomID
	}
	if len(missing) > 0 {
		return nil, missing, nil
	}

	upvoteCmds := make([]*redis.StringCmd, len(questionIDs))
	pipe = f.rdb.Pipeline()
	for i, questionID := range questionIDs {
		upvoteCmds[i] = pipe.HGet(ctx, keys.RoomUpvotes(rooms[i]), questionID)
	}
	if _, err := pipe.Exec(ctx); err != nil && !errors.Is(err, redis.Nil) {
		return nil, nil, fmt.Errorf("flusher: read question upvotes: %w", err)
	}

	var rows []questionRow
	for i, cmd := range upvoteCmds {
		raw, err := cmd.Result()
		if errors.Is(err, redis.Nil) {
			missing = append(missing, questionIDs[i])
			continue
		}
		if err != nil {
			return nil, nil, fmt.Errorf("flusher: read question %s: %w", questionIDs[i], err)
		}
		upvotes, err := strconv.ParseInt(raw, 10, 64)
		if err != nil {
			f.logger.Warn("flusher: skip invalid question counter",
				"question", questionIDs[i], "value", raw, "err", err)
			continue
		}
		rows = append(rows, questionRow{
			questionID: questionIDs[i],
			roomID:     rooms[i],
			upvotes:    upvotes,
		})
	}
	if len(missing) > 0 {
		return nil, missing, nil
	}

	sort.Slice(rows, func(i, j int) bool { return rows[i].questionID < rows[j].questionID })
	return rows, nil, nil
}

func (f *Flusher) writeQuestions(ctx context.Context, rows []questionRow) error {
	for start := 0; start < len(rows); start += maxRowsPerStatement {
		end := start + maxRowsPerStatement
		if end > len(rows) {
			end = len(rows)
		}
		chunk := rows[start:end]

		var query strings.Builder
		query.WriteString("INSERT INTO questions (id, room_id, body, upvotes) VALUES ")
		args := make([]any, 0, len(chunk)*3)
		for i, row := range chunk {
			if i > 0 {
				query.WriteString(", ")
			}
			query.WriteString("($")
			query.WriteString(strconv.Itoa(len(args) + 1))
			query.WriteString(", $")
			query.WriteString(strconv.Itoa(len(args) + 2))
			query.WriteString(", '', $")
			query.WriteString(strconv.Itoa(len(args) + 3))
			query.WriteString(")")
			args = append(args, row.questionID, row.roomID, row.upvotes)
		}
		// GREATEST keeps the stored total monotonic across a Redis reset, the
		// same way the poll counter upsert does.
		query.WriteString(" ON CONFLICT (id) DO UPDATE SET upvotes = GREATEST(questions.upvotes, EXCLUDED.upvotes)")

		if _, err := f.db.Exec(ctx, query.String(), args...); err != nil {
			return fmt.Errorf("flusher: upsert questions: %w", err)
		}
	}
	return nil
}

func toStrings(value any) []string {
	switch v := value.(type) {
	case []string:
		return v
	case []any:
		out := make([]string, 0, len(v))
		for _, item := range v {
			if s, ok := item.(string); ok {
				out = append(out, s)
			}
		}
		return out
	default:
		return nil
	}
}

func stringArgs(values []string) []any {
	args := make([]any, len(values))
	for i, value := range values {
		args[i] = value
	}
	return args
}

func newOrigin() string {
	var buf [8]byte
	if _, err := rand.Read(buf[:]); err == nil {
		return hex.EncodeToString(buf[:])
	}
	return fmt.Sprintf("flusher-%d", time.Now().UnixNano())
}
