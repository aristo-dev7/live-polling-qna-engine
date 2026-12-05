package flusher

import (
	"context"
	"errors"
	"io"
	"log/slog"
	"reflect"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/alicebob/miniredis/v2"
	"github.com/jackc/pgx/v5/pgconn"
	"github.com/redis/go-redis/v9"

	"livepolling/internal/keys"
)

type execCall struct {
	sql  string
	args []any
}

type fakeExecer struct {
	mu      sync.Mutex
	calls   []execCall
	err     error
	block   <-chan struct{}
	entered chan<- struct{}
}

func (f *fakeExecer) Exec(ctx context.Context, sql string, args ...any) (pgconn.CommandTag, error) {
	if f.entered != nil {
		select {
		case f.entered <- struct{}{}:
		default:
		}
	}
	if f.block != nil {
		select {
		case <-f.block:
		case <-ctx.Done():
			return pgconn.CommandTag{}, ctx.Err()
		}
	}

	f.mu.Lock()
	defer f.mu.Unlock()
	if f.err != nil {
		return pgconn.CommandTag{}, f.err
	}
	f.calls = append(f.calls, execCall{sql: sql, args: append([]any(nil), args...)})
	return pgconn.NewCommandTag("INSERT 0 1"), nil
}

func (f *fakeExecer) snapshot() []execCall {
	f.mu.Lock()
	defer f.mu.Unlock()
	return append([]execCall(nil), f.calls...)
}

func newRig(t *testing.T) (*Flusher, *fakeExecer, *redis.Client) {
	t.Helper()

	mr := miniredis.RunT(t)
	rdb := redis.NewClient(&redis.Options{Addr: mr.Addr()})
	t.Cleanup(func() { _ = rdb.Close() })

	db := &fakeExecer{}
	f := New(db, rdb, time.Hour)
	f.logger = slog.New(slog.NewTextHandler(io.Discard, nil))
	return f, db, rdb
}

func waitFor(t *testing.T, what string, cond func() bool) {
	t.Helper()

	deadline := time.Now().Add(3 * time.Second)
	for time.Now().Before(deadline) {
		if cond() {
			return
		}
		time.Sleep(5 * time.Millisecond)
	}
	t.Fatalf("timed out waiting for %s", what)
}

func assertSetEmpty(t *testing.T, rdb *redis.Client, key string) {
	t.Helper()

	n, err := rdb.SCard(context.Background(), key).Result()
	if err != nil {
		t.Fatalf("read %s: %v", key, err)
	}
	if n != 0 {
		t.Fatalf("%s size = %d, want 0", key, n)
	}
}

func TestFlushUpsertsPollVotes(t *testing.T) {
	f, db, rdb := newRig(t)
	ctx := context.Background()

	if err := rdb.Set(ctx, keys.PollRoom("poll-1"), "room-1", 0).Err(); err != nil {
		t.Fatalf("seed poll room: %v", err)
	}
	if err := rdb.HSet(ctx, keys.PollCounts("poll-1"), "opt-a", 3, "opt-b", 1).Err(); err != nil {
		t.Fatalf("seed poll counts: %v", err)
	}
	if err := rdb.SAdd(ctx, keys.DirtyPolls, "poll-1").Err(); err != nil {
		t.Fatalf("seed dirty poll: %v", err)
	}

	if err := f.Flush(ctx); err != nil {
		t.Fatalf("flush: %v", err)
	}

	calls := db.snapshot()
	if len(calls) != 3 {
		t.Fatalf("exec calls = %d, want 3 (rooms, polls, poll_options)", len(calls))
	}
	if !strings.Contains(calls[0].sql, "INSERT INTO rooms") {
		t.Fatalf("first statement does not upsert rooms: %s", calls[0].sql)
	}
	if !strings.Contains(calls[1].sql, "INSERT INTO polls") {
		t.Fatalf("second statement does not upsert polls: %s", calls[1].sql)
	}

	options := pollOptionCalls(calls)
	if len(options) != 1 {
		t.Fatalf("poll_options statements = %d, want 1", len(options))
	}
	if !strings.Contains(options[0].sql, "ON CONFLICT (id) DO UPDATE SET votes = GREATEST(") {
		t.Fatalf("sql has no monotonic poll conflict clause: %s", options[0].sql)
	}

	wantArgs := []any{"opt-a", "poll-1", int64(3), "opt-b", "poll-1", int64(1)}
	if !reflect.DeepEqual(options[0].args, wantArgs) {
		t.Fatalf("args = %#v, want %#v", options[0].args, wantArgs)
	}
	assertSetEmpty(t, rdb, keys.DirtyPolls)
	assertSetEmpty(t, rdb, keys.DirtyPolls+":inflight:"+f.origin)
}

func pollOptionCalls(calls []execCall) []execCall {
	var out []execCall
	for _, call := range calls {
		if strings.Contains(call.sql, "INSERT INTO poll_options") {
			out = append(out, call)
		}
	}
	return out
}

func questionCalls(calls []execCall) []execCall {
	var out []execCall
	for _, call := range calls {
		if strings.Contains(call.sql, "INSERT INTO questions") {
			out = append(out, call)
		}
	}
	return out
}

func TestFlushUpsertsQuestionUpvotes(t *testing.T) {
	f, db, rdb := newRig(t)
	ctx := context.Background()

	if err := rdb.Set(ctx, keys.QuestionRoom("question-1"), "room-1", 0).Err(); err != nil {
		t.Fatalf("seed question room: %v", err)
	}
	if err := rdb.HSet(ctx, keys.RoomUpvotes("room-1"), "question-1", 5).Err(); err != nil {
		t.Fatalf("seed room upvotes: %v", err)
	}
	if err := rdb.SAdd(ctx, keys.DirtyQuestions, "question-1").Err(); err != nil {
		t.Fatalf("seed dirty question: %v", err)
	}

	if err := f.Flush(ctx); err != nil {
		t.Fatalf("flush: %v", err)
	}

	calls := db.snapshot()
	if len(calls) != 2 {
		t.Fatalf("exec calls = %d, want 2 (rooms, questions)", len(calls))
	}
	if !strings.Contains(calls[0].sql, "INSERT INTO rooms") {
		t.Fatalf("first statement does not upsert rooms: %s", calls[0].sql)
	}
	questions := questionCalls(calls)
	if len(questions) != 1 {
		t.Fatalf("question statements = %d, want 1", len(questions))
	}
	if !strings.Contains(questions[0].sql, "ON CONFLICT (id) DO UPDATE SET upvotes = GREATEST(") {
		t.Fatalf("sql has no monotonic question conflict clause: %s", questions[0].sql)
	}

	wantArgs := []any{"question-1", "room-1", int64(5)}
	if !reflect.DeepEqual(questions[0].args, wantArgs) {
		t.Fatalf("args = %#v, want %#v", questions[0].args, wantArgs)
	}
	assertSetEmpty(t, rdb, keys.DirtyQuestions)
	assertSetEmpty(t, rdb, keys.DirtyQuestions+":inflight:"+f.origin)
}

func TestFlushKeepsUnmappedQuestionDirty(t *testing.T) {
	f, db, rdb := newRig(t)
	ctx := context.Background()

	if err := rdb.HSet(ctx, keys.RoomUpvotes("room-2"), "question-2", 9).Err(); err != nil {
		t.Fatalf("seed room upvotes: %v", err)
	}
	if err := rdb.SAdd(ctx, keys.DirtyQuestions, "question-2").Err(); err != nil {
		t.Fatalf("seed dirty question: %v", err)
	}

	err := f.Flush(ctx)
	if err == nil {
		t.Fatal("flush succeeded, want a missing room mapping error")
	}
	if calls := db.snapshot(); len(calls) != 0 {
		t.Fatalf("exec calls = %d, want 0", len(calls))
	}

	dirty, err := rdb.SIsMember(ctx, keys.DirtyQuestions, "question-2").Result()
	if err != nil {
		t.Fatalf("read dirty question: %v", err)
	}
	if !dirty {
		t.Fatal("unmapped question was dropped from the dirty set")
	}
}

func TestFlushKeepsPollDirtyWhenCountersVanished(t *testing.T) {
	f, db, rdb := newRig(t)
	ctx := context.Background()

	if err := rdb.Set(ctx, keys.PollRoom("poll-1"), "room-1", 0).Err(); err != nil {
		t.Fatalf("seed poll room: %v", err)
	}
	if err := rdb.SAdd(ctx, keys.DirtyPolls, "poll-1").Err(); err != nil {
		t.Fatalf("seed dirty poll: %v", err)
	}

	if err := f.Flush(ctx); err == nil {
		t.Fatal("flush succeeded, want a missing counter error")
	}
	if calls := db.snapshot(); len(calls) != 0 {
		t.Fatalf("exec calls = %d, want 0", len(calls))
	}

	dirty, err := rdb.SIsMember(ctx, keys.DirtyPolls, "poll-1").Result()
	if err != nil {
		t.Fatalf("read dirty poll: %v", err)
	}
	if !dirty {
		t.Fatal("poll with vanished counters was dropped from the dirty set")
	}
}

func TestFlushRecoversForeignInflightClaims(t *testing.T) {
	f, db, rdb := newRig(t)
	ctx := context.Background()

	if err := rdb.Set(ctx, keys.PollRoom("poll-1"), "room-1", 0).Err(); err != nil {
		t.Fatalf("seed poll room: %v", err)
	}
	if err := rdb.HSet(ctx, keys.PollCounts("poll-1"), "opt-a", 4).Err(); err != nil {
		t.Fatalf("seed poll counts: %v", err)
	}
	// A crashed flusher left the ID in its own in-flight set.
	if err := rdb.SAdd(ctx, keys.DirtyPolls+":inflight:crashed-instance", "poll-1").Err(); err != nil {
		t.Fatalf("seed inflight: %v", err)
	}

	if err := f.Flush(ctx); err != nil {
		t.Fatalf("flush: %v", err)
	}

	options := pollOptionCalls(db.snapshot())
	if len(options) != 1 {
		t.Fatalf("poll_options statements = %d, want 1", len(options))
	}
	if got := options[0].args[2]; got != int64(4) {
		t.Fatalf("votes = %v, want 4", got)
	}
	assertSetEmpty(t, rdb, keys.DirtyPolls+":inflight:crashed-instance")
}

func TestFlushRestoresDirtyIDsOnDatabaseError(t *testing.T) {
	f, db, rdb := newRig(t)
	ctx := context.Background()
	db.err = errors.New("database unavailable")

	if err := rdb.Set(ctx, keys.PollRoom("poll-1"), "room-1", 0).Err(); err != nil {
		t.Fatalf("seed poll room: %v", err)
	}
	if err := rdb.HSet(ctx, keys.PollCounts("poll-1"), "opt-a", 1).Err(); err != nil {
		t.Fatalf("seed poll counts: %v", err)
	}
	if err := rdb.SAdd(ctx, keys.DirtyPolls, "poll-1").Err(); err != nil {
		t.Fatalf("seed dirty poll: %v", err)
	}
	if err := rdb.Set(ctx, keys.QuestionRoom("question-1"), "room-1", 0).Err(); err != nil {
		t.Fatalf("seed question room: %v", err)
	}
	if err := rdb.HSet(ctx, keys.RoomUpvotes("room-1"), "question-1", 2).Err(); err != nil {
		t.Fatalf("seed room upvotes: %v", err)
	}
	if err := rdb.SAdd(ctx, keys.DirtyQuestions, "question-1").Err(); err != nil {
		t.Fatalf("seed dirty question: %v", err)
	}

	err := f.Flush(ctx)
	if err == nil {
		t.Fatal("flush succeeded, want database error")
	}
	if !strings.Contains(err.Error(), "database unavailable") {
		t.Fatalf("error = %v, want database error", err)
	}

	dirtyPoll, err := rdb.SIsMember(ctx, keys.DirtyPolls, "poll-1").Result()
	if err != nil {
		t.Fatalf("read dirty poll: %v", err)
	}
	if !dirtyPoll {
		t.Fatal("dirty poll was not restored")
	}
	dirtyQuestion, err := rdb.SIsMember(ctx, keys.DirtyQuestions, "question-1").Result()
	if err != nil {
		t.Fatalf("read dirty question: %v", err)
	}
	if !dirtyQuestion {
		t.Fatal("dirty question was not restored")
	}
	assertSetEmpty(t, rdb, keys.DirtyPolls+":inflight:"+f.origin)
	assertSetEmpty(t, rdb, keys.DirtyQuestions+":inflight:"+f.origin)
}

func TestVotesDuringFlushAreNotLost(t *testing.T) {
	f, db, rdb := newRig(t)
	ctx := context.Background()

	block := make(chan struct{})
	entered := make(chan struct{}, 1)
	db.block = block
	db.entered = entered

	if err := rdb.Set(ctx, keys.PollRoom("poll-1"), "room-1", 0).Err(); err != nil {
		t.Fatalf("seed poll room: %v", err)
	}
	if err := rdb.HSet(ctx, keys.PollCounts("poll-1"), "opt-a", 1).Err(); err != nil {
		t.Fatalf("seed poll counts: %v", err)
	}
	if err := rdb.SAdd(ctx, keys.DirtyPolls, "poll-1").Err(); err != nil {
		t.Fatalf("seed dirty poll: %v", err)
	}

	done := make(chan error, 1)
	go func() { done <- f.Flush(ctx) }()

	select {
	case <-entered:
	case <-time.After(3 * time.Second):
		t.Fatal("flush did not reach the database")
	}

	// Simulate a vote arriving after the flusher read the counter but before
	// the database write completed.
	if err := rdb.HIncrBy(ctx, keys.PollCounts("poll-1"), "opt-a", 1).Err(); err != nil {
		t.Fatalf("increment vote: %v", err)
	}
	if err := rdb.SAdd(ctx, keys.DirtyPolls, "poll-1").Err(); err != nil {
		t.Fatalf("mark poll dirty: %v", err)
	}

	close(block)
	if err := <-done; err != nil {
		t.Fatalf("first flush: %v", err)
	}

	dirty, err := rdb.SIsMember(ctx, keys.DirtyPolls, "poll-1").Result()
	if err != nil {
		t.Fatalf("read dirty poll: %v", err)
	}
	if !dirty {
		t.Fatal("vote recorded during flush was lost")
	}

	if err := f.Flush(ctx); err != nil {
		t.Fatalf("second flush: %v", err)
	}

	calls := pollOptionCalls(db.snapshot())
	if len(calls) != 2 {
		t.Fatalf("poll_options statements = %d, want 2", len(calls))
	}
	if got := calls[1].args[2]; got != int64(2) {
		t.Fatalf("second flush votes = %v, want 2", got)
	}
	assertSetEmpty(t, rdb, keys.DirtyPolls)
}

func TestFlushWithoutDirtyIDsDoesNothing(t *testing.T) {
	f, db, _ := newRig(t)

	if err := f.Flush(context.Background()); err != nil {
		t.Fatalf("flush: %v", err)
	}
	if calls := db.snapshot(); len(calls) != 0 {
		t.Fatalf("exec calls = %d, want 0", len(calls))
	}
}

func TestRunFlushesOnShutdown(t *testing.T) {
	f, db, rdb := newRig(t)
	ctx, cancel := context.WithCancel(context.Background())

	done := make(chan error, 1)
	go func() { done <- f.Run(ctx) }()

	waitFor(t, "flusher running", func() bool {
		f.mu.Lock()
		defer f.mu.Unlock()
		return f.running
	})

	if err := rdb.Set(context.Background(), keys.PollRoom("poll-1"), "room-1", 0).Err(); err != nil {
		t.Fatalf("seed poll room: %v", err)
	}
	if err := rdb.HSet(context.Background(), keys.PollCounts("poll-1"), "opt-a", 2).Err(); err != nil {
		t.Fatalf("seed poll counts: %v", err)
	}
	if err := rdb.SAdd(context.Background(), keys.DirtyPolls, "poll-1").Err(); err != nil {
		t.Fatalf("seed dirty poll: %v", err)
	}

	cancel()
	select {
	case err := <-done:
		if err != nil {
			t.Fatalf("run: %v", err)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("flusher did not stop")
	}

	calls := pollOptionCalls(db.snapshot())
	if len(calls) != 1 {
		t.Fatalf("poll_options statements = %d, want 1", len(calls))
	}
	if got := calls[0].args[2]; got != int64(2) {
		t.Fatalf("shutdown flush votes = %v, want 2", got)
	}
}

func TestRunTwiceFails(t *testing.T) {
	f, _, _ := newRig(t)
	ctx, cancel := context.WithCancel(context.Background())

	done := make(chan error, 1)
	go func() { done <- f.Run(ctx) }()

	waitFor(t, "flusher running", func() bool {
		f.mu.Lock()
		defer f.mu.Unlock()
		return f.running
	})

	if err := f.Run(context.Background()); !errors.Is(err, ErrAlreadyRunning) {
		t.Fatalf("second Run error = %v, want %v", err, ErrAlreadyRunning)
	}

	cancel()
	if err := <-done; err != nil {
		t.Fatalf("first Run error = %v", err)
	}
}

func TestFlushUnavailableWithoutClients(t *testing.T) {
	f := New(nil, nil, time.Hour)
	if err := f.Flush(context.Background()); !errors.Is(err, ErrUnavailable) {
		t.Fatalf("Flush error = %v, want %v", err, ErrUnavailable)
	}
}
