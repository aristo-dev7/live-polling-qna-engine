package hub

import (
	"context"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/alicebob/miniredis/v2"
	"github.com/gorilla/websocket"
	"github.com/redis/go-redis/v9"

	"livepolling/internal/keys"
)

func newTestRig(t *testing.T) (*Hub, *redis.Client, string) {
	t.Helper()

	mr := miniredis.RunT(t)
	rdb := redis.NewClient(&redis.Options{Addr: mr.Addr()})
	t.Cleanup(func() { _ = rdb.Close() })

	h := New()

	mux := http.NewServeMux()
	mux.Handle("GET /ws/{roomId}", NewHandler(h, rdb))

	srv := httptest.NewServer(mux)
	t.Cleanup(srv.Close)
	t.Cleanup(h.Close)

	return h, rdb, "ws" + strings.TrimPrefix(srv.URL, "http")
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

func TestVoteAndUpvoteWriteRedis(t *testing.T) {
	h, rdb, wsBase := newTestRig(t)
	ctx := context.Background()

	conn := dial(t, wsBase+"/ws/room-1")
	eventually(t, "client registration", func() bool { return h.ClientCount("room-1") == 1 })

	vote := InboundMessage{Type: TypeVote, PollID: "poll-1", OptionID: "opt-a"}
	if err := conn.WriteJSON(vote); err != nil {
		t.Fatalf("write vote: %v", err)
	}

	eventually(t, "vote counter", func() bool {
		votes, err := rdb.HGet(ctx, keys.PollCounts("poll-1"), "opt-a").Int()
		return err == nil && votes == 1
	})
	dirty, err := rdb.SIsMember(ctx, keys.DirtyPolls, "poll-1").Result()
	if err != nil {
		t.Fatalf("read dirty polls: %v", err)
	}
	if !dirty {
		t.Fatal("poll was not marked dirty")
	}

	upvote := InboundMessage{Type: TypeUpvoteQuestion, QuestionID: "question-1"}
	if err := conn.WriteJSON(upvote); err != nil {
		t.Fatalf("write upvote: %v", err)
	}

	eventually(t, "upvote counter", func() bool {
		upvotes, err := rdb.HGet(ctx, keys.RoomUpvotes("room-1"), "question-1").Int()
		return err == nil && upvotes == 1
	})
	dirty, err = rdb.SIsMember(ctx, keys.DirtyQuestions, "question-1").Result()
	if err != nil {
		t.Fatalf("read dirty questions: %v", err)
	}
	if !dirty {
		t.Fatal("question was not marked dirty")
	}

	// A second vote accumulates rather than overwriting.
	if err := conn.WriteJSON(vote); err != nil {
		t.Fatalf("write second vote: %v", err)
	}
	eventually(t, "second vote", func() bool {
		votes, err := rdb.HGet(ctx, keys.PollCounts("poll-1"), "opt-a").Int()
		return err == nil && votes == 2
	})
}

func TestBroadcastReachesRoomClients(t *testing.T) {
	h, _, wsBase := newTestRig(t)

	const clients = 3
	conns := make([]*websocket.Conn, 0, clients)
	for i := 0; i < clients; i++ {
		conns = append(conns, dial(t, wsBase+"/ws/room-1"))
	}
	eventually(t, "all clients registered", func() bool { return h.ClientCount("room-1") == clients })

	payload := []byte(`{"type":"delta","room_id":"room-1"}`)
	delivered, dropped := h.Broadcast("room-1", payload)
	if delivered != clients || dropped != 0 {
		t.Fatalf("broadcast delivered=%d dropped=%d, want %d/0", delivered, dropped, clients)
	}

	for i, conn := range conns {
		_ = conn.SetReadDeadline(time.Now().Add(3 * time.Second))
		_, data, err := conn.ReadMessage()
		if err != nil {
			t.Fatalf("client %d read: %v", i, err)
		}
		if string(data) != string(payload) {
			t.Fatalf("client %d got %q, want %q", i, data, payload)
		}
	}

	_ = conns[0].Close()
	eventually(t, "client removal", func() bool { return h.ClientCount("room-1") == clients-1 })

	delivered, dropped = h.Broadcast("room-1", payload)
	if delivered != clients-1 || dropped != 0 {
		t.Fatalf("second broadcast delivered=%d dropped=%d, want %d/0", delivered, dropped, clients-1)
	}

	// Broadcasting to an empty room must be a harmless no-op.
	if delivered, dropped := h.Broadcast("missing", payload); delivered != 0 || dropped != 0 {
		t.Fatalf("empty room broadcast delivered=%d dropped=%d", delivered, dropped)
	}
}

func TestBroadcastConcurrentWithDisconnects(t *testing.T) {
	h, _, wsBase := newTestRig(t)

	const clientCount = 12
	conns := make([]*websocket.Conn, 0, clientCount)
	for i := 0; i < clientCount; i++ {
		conns = append(conns, dial(t, wsBase+"/ws/room-1"))
	}
	eventually(t, "all clients registered", func() bool { return h.ClientCount("room-1") == clientCount })

	start := make(chan struct{})
	var wg sync.WaitGroup

	for i := 0; i < 6; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			<-start
			for j := 0; j < 250; j++ {
				h.Broadcast("room-1", []byte(`{"type":"tick"}`))
			}
		}()
	}

	for _, conn := range conns {
		wg.Add(1)
		go func(c *websocket.Conn) {
			defer wg.Done()
			<-start
			_ = c.WriteControl(websocket.CloseMessage,
				websocket.FormatCloseMessage(websocket.CloseNormalClosure, "done"),
				time.Now().Add(time.Second))
			_ = c.Close()
		}(conn)
	}

	close(start)
	wg.Wait()

	eventually(t, "all clients removed", func() bool { return h.ClientCount("room-1") == 0 })

	h.Close()
	if rooms := h.Rooms(); rooms != 0 {
		t.Fatalf("hub still tracks %d rooms after close", rooms)
	}
	if delivered, dropped := h.Broadcast("room-1", []byte(`{"type":"tick"}`)); delivered != 0 || dropped != 0 {
		t.Fatalf("broadcast after close delivered=%d dropped=%d", delivered, dropped)
	}
}
