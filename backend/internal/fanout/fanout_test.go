package fanout

import (
	"context"
	"encoding/json"
	"errors"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/alicebob/miniredis/v2"
	"github.com/gorilla/websocket"
	"github.com/redis/go-redis/v9"

	"livepolling/internal/hub"
	"livepolling/internal/keys"
)

func newRig(t *testing.T, interval time.Duration) (*Fanout, *hub.Hub, *redis.Client, string) {
	t.Helper()

	mr := miniredis.RunT(t)
	rdb := redis.NewClient(&redis.Options{Addr: mr.Addr()})
	t.Cleanup(func() { _ = rdb.Close() })

	h := hub.New()

	mux := http.NewServeMux()
	mux.Handle("GET /ws/{roomId}", hub.NewHandler(h, rdb))

	srv := httptest.NewServer(mux)
	t.Cleanup(srv.Close)
	t.Cleanup(h.Close)

	f := New(h, rdb, interval)
	return f, h, rdb, "ws" + strings.TrimPrefix(srv.URL, "http")
}

func dial(t *testing.T, url string) *websocket.Conn {
	t.Helper()

	conn, resp, err := websocket.DefaultDialer.Dial(url, nil)
	if err != nil {
		status := 0
		if resp != nil {
			status = resp.StatusCode
		}
		t.Fatalf("dial %s: %v (status %d)", url, err, status)
	}
	t.Cleanup(func() { _ = conn.Close() })
	return conn
}

func eventually(t *testing.T, what string, cond func() bool) {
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

func start(t *testing.T, f *Fanout) context.CancelFunc {
	t.Helper()

	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan error, 1)
	go func() { done <- f.Run(ctx) }()

	t.Cleanup(func() {
		cancel()
		select {
		case err := <-done:
			if err != nil {
				t.Errorf("fanout run: %v", err)
			}
		case <-time.After(3 * time.Second):
			t.Error("fanout did not stop")
		}
	})
	return cancel
}

func waitSubscribed(t *testing.T, f *Fanout) {
	t.Helper()

	select {
	case <-f.subReady:
	case <-time.After(3 * time.Second):
		t.Fatal("timed out waiting for pub/sub subscription")
	}
}

func readDelta(t *testing.T, conn *websocket.Conn) Delta {
	t.Helper()

	if err := conn.SetReadDeadline(time.Now().Add(3 * time.Second)); err != nil {
		t.Fatalf("set read deadline: %v", err)
	}
	_, data, err := conn.ReadMessage()
	if err != nil {
		t.Fatalf("read delta: %v", err)
	}
	var delta Delta
	if err := json.Unmarshal(data, &delta); err != nil {
		t.Fatalf("decode delta %q: %v", data, err)
	}
	return delta
}

func TestCoalescesDeltasIntoOneBatch(t *testing.T) {
	f, h, _, wsBase := newRig(t, 20*time.Millisecond)
	conn := dial(t, wsBase+"/ws/room-1")
	eventually(t, "client registration", func() bool { return h.ClientCount("room-1") == 1 })

	f.RecordVote("room-1", "poll-1", "opt-a")
	f.RecordVote("room-1", "poll-1", "opt-a")
	f.RecordVote("room-1", "poll-1", "opt-a")
	f.RecordVote("room-1", "poll-1", "opt-b")
	f.RecordUpvote("room-1", "question-1")
	f.RecordUpvote("room-1", "question-1")

	start(t, f)

	delta := readDelta(t, conn)
	if delta.Type != MessageType {
		t.Fatalf("type = %q, want %q", delta.Type, MessageType)
	}
	if delta.RoomID != "room-1" {
		t.Fatalf("room_id = %q, want room-1", delta.RoomID)
	}
	if got := delta.Polls["poll-1"]["opt-a"]; got != 3 {
		t.Fatalf("opt-a votes = %d, want 3", got)
	}
	if got := delta.Polls["poll-1"]["opt-b"]; got != 1 {
		t.Fatalf("opt-b votes = %d, want 1", got)
	}
	if got := delta.Questions["question-1"]; got != 2 {
		t.Fatalf("question-1 upvotes = %d, want 2", got)
	}
	if delta.Timestamp == 0 {
		t.Fatal("timestamp was not set")
	}
}

func TestPublishesBatchToDeltaChannel(t *testing.T) {
	f, _, rdb, _ := newRig(t, 20*time.Millisecond)

	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
	defer cancel()

	ps := rdb.Subscribe(ctx, keys.DeltaChannel("room-1"))
	defer func() { _ = ps.Close() }()

	f.RecordVote("room-1", "poll-1", "opt-a")
	f.RecordVote("room-1", "poll-1", "opt-a")

	start(t, f)

	msg, err := ps.ReceiveMessage(ctx)
	if err != nil {
		t.Fatalf("receive published delta: %v", err)
	}
	if msg.Channel != keys.DeltaChannel("room-1") {
		t.Fatalf("channel = %q, want %q", msg.Channel, keys.DeltaChannel("room-1"))
	}

	var delta Delta
	if err := json.Unmarshal([]byte(msg.Payload), &delta); err != nil {
		t.Fatalf("decode published delta: %v", err)
	}
	if got := delta.Polls["poll-1"]["opt-a"]; got != 2 {
		t.Fatalf("published opt-a votes = %d, want 2", got)
	}
	if delta.Origin == "" {
		t.Fatal("published delta has no origin")
	}
}

func TestRemoteDeltasReachLocalClients(t *testing.T) {
	f, h, rdb, wsBase := newRig(t, 20*time.Millisecond)
	conn := dial(t, wsBase+"/ws/room-1")
	eventually(t, "client registration", func() bool { return h.ClientCount("room-1") == 1 })

	start(t, f)
	waitSubscribed(t, f)

	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
	defer cancel()

	// A batch published with this instance's own origin must be ignored.
	own, err := json.Marshal(Delta{Type: MessageType, RoomID: "room-1", Origin: f.origin})
	if err != nil {
		t.Fatalf("marshal own delta: %v", err)
	}
	if err := rdb.Publish(ctx, keys.DeltaChannel("room-1"), own).Err(); err != nil {
		t.Fatalf("publish own delta: %v", err)
	}

	remote := Delta{
		Type:      MessageType,
		RoomID:    "room-1",
		Polls:     map[string]map[string]int64{"poll-1": {"opt-a": 7}},
		Questions: map[string]int64{"question-1": 2},
		Origin:    "other-instance",
	}
	payload, err := json.Marshal(remote)
	if err != nil {
		t.Fatalf("marshal remote delta: %v", err)
	}
	if err := rdb.Publish(ctx, keys.DeltaChannel("room-1"), payload).Err(); err != nil {
		t.Fatalf("publish remote delta: %v", err)
	}

	delta := readDelta(t, conn)
	if delta.Origin != "other-instance" {
		t.Fatalf("origin = %q, want other-instance", delta.Origin)
	}
	if got := delta.Polls["poll-1"]["opt-a"]; got != 7 {
		t.Fatalf("remote opt-a votes = %d, want 7", got)
	}
}

func TestFlushesPendingDeltasOnShutdown(t *testing.T) {
	f, h, _, wsBase := newRig(t, time.Hour)
	conn := dial(t, wsBase+"/ws/room-1")
	eventually(t, "client registration", func() bool { return h.ClientCount("room-1") == 1 })

	cancel := start(t, f)
	f.RecordVote("room-1", "poll-1", "opt-a")
	f.RecordVote("room-1", "poll-1", "opt-a")
	cancel()

	delta := readDelta(t, conn)
	if got := delta.Polls["poll-1"]["opt-a"]; got != 2 {
		t.Fatalf("shutdown flush opt-a votes = %d, want 2", got)
	}
}

func TestConcurrentRecordsAreCoalescedSafely(t *testing.T) {
	f, h, _, wsBase := newRig(t, 5*time.Millisecond)
	conn := dial(t, wsBase+"/ws/room-1")
	eventually(t, "client registration", func() bool { return h.ClientCount("room-1") == 1 })

	start(t, f)

	const (
		writers = 8
		perGo   = 200
		total   = writers * perGo
	)

	var wg sync.WaitGroup
	for i := 0; i < writers; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for j := 0; j < perGo; j++ {
				f.RecordVote("room-1", "poll-1", "opt-a")
				f.RecordUpvote("room-1", "question-1")
			}
		}()
	}
	wg.Wait()

	var votes, upvotes int64
	deadline := time.Now().Add(3 * time.Second)
	for votes < total && time.Now().Before(deadline) {
		delta := readDelta(t, conn)
		votes += delta.Polls["poll-1"]["opt-a"]
		upvotes += delta.Questions["question-1"]
		if votes > total || upvotes > total {
			t.Fatalf("over-counted: votes=%d upvotes=%d want %d", votes, upvotes, total)
		}
	}
	if votes != total || upvotes != total {
		t.Fatalf("coalesced votes=%d upvotes=%d, want %d each", votes, upvotes, total)
	}
}

func TestRunTwiceFails(t *testing.T) {
	f := New(hub.New(), nil, time.Hour)

	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan error, 1)
	go func() { done <- f.Run(ctx) }()

	waitSubscribed(t, f)

	if err := f.Run(context.Background()); !errors.Is(err, ErrAlreadyRunning) {
		t.Fatalf("second Run error = %v, want %v", err, ErrAlreadyRunning)
	}

	cancel()
	if err := <-done; err != nil {
		t.Fatalf("first Run error = %v", err)
	}
}
