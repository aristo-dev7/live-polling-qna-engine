// Package hub owns the websocket connection registry and the hot write path
// for votes and question upvotes.
//
// Fan-out is deliberately not performed here: the hot path only mutates Redis
// counters and records dirty IDs. A separate throttled publisher (Phase 3)
// coalesces those deltas and calls Broadcast.
package hub

import (
	"encoding/json"
	"sync"
)

// Hub tracks the websocket clients of every room.
//
// The send channel of a client is only ever closed while the hub's write lock
// is held, and Broadcast sends while holding the read lock. That pairing makes
// sends and channel closes mutually exclusive, so neither can panic.
type Hub struct {
	mu     sync.RWMutex
	rooms  map[string]map[*Client]struct{}
	closed bool
}

// New creates an empty hub.
func New() *Hub {
	return &Hub{rooms: make(map[string]map[*Client]struct{})}
}

// NewHub is an alias for New kept for readability at call sites.
func NewHub() *Hub { return New() }

// register adds a client to its room. It reports false when the hub has
// already been closed.
func (h *Hub) register(c *Client) bool {
	h.mu.Lock()
	defer h.mu.Unlock()

	if h.closed {
		return false
	}
	clients, ok := h.rooms[c.roomID]
	if !ok {
		clients = make(map[*Client]struct{})
		h.rooms[c.roomID] = clients
	}
	clients[c] = struct{}{}
	return true
}

// unregister removes a client and closes its send channel exactly once. The
// close is idempotent so both pumps may call this safely.
func (h *Hub) unregister(c *Client) {
	h.mu.Lock()
	defer h.mu.Unlock()

	if clients, ok := h.rooms[c.roomID]; ok {
		delete(clients, c)
		if len(clients) == 0 {
			delete(h.rooms, c.roomID)
		}
	}
	c.closeSend()
}

// Broadcast delivers payload to every client in the room without blocking a
// slow consumer. Clients whose buffer is full are disconnected so they
// reconnect and resync with a full snapshot instead of drifting silently. It
// returns the number of clients the payload was queued for and the number of
// clients that were dropped for being too slow.
func (h *Hub) Broadcast(roomID string, payload []byte) (delivered, dropped int) {
	h.mu.RLock()
	var slow []*Client
	for c := range h.rooms[roomID] {
		select {
		case c.send <- payload:
			delivered++
		default:
			dropped++
			slow = append(slow, c)
		}
	}
	h.mu.RUnlock()

	for _, c := range slow {
		h.disconnect(c)
	}
	return delivered, dropped
}

// disconnect removes a client and closes its connection. It must be called
// without the hub lock held because unregister takes the write lock.
func (h *Hub) disconnect(c *Client) {
	h.unregister(c)
	_ = c.conn.Close()
}

// BroadcastJSON marshals payload and broadcasts it to the room.
func (h *Hub) BroadcastJSON(roomID string, payload any) (delivered, dropped int, err error) {
	data, err := json.Marshal(payload)
	if err != nil {
		return 0, 0, err
	}
	delivered, dropped = h.Broadcast(roomID, data)
	return delivered, dropped, nil
}

// Send queues payload for one client. It reports false when the client is no
// longer registered or its buffer is full.
func (h *Hub) Send(c *Client, payload []byte) bool {
	h.mu.RLock()
	defer h.mu.RUnlock()

	if _, ok := h.rooms[c.roomID][c]; !ok {
		return false
	}
	select {
	case c.send <- payload:
		return true
	default:
		return false
	}
}

// ClientCount returns the number of clients currently connected to a room.
func (h *Hub) ClientCount(roomID string) int {
	h.mu.RLock()
	defer h.mu.RUnlock()
	return len(h.rooms[roomID])
}

// Rooms returns the number of rooms with at least one connected client.
func (h *Hub) Rooms() int {
	h.mu.RLock()
	defer h.mu.RUnlock()
	return len(h.rooms)
}

// Close disconnects every client and rejects future registrations. It is safe
// to call more than once.
func (h *Hub) Close() {
	h.mu.Lock()
	defer h.mu.Unlock()

	if h.closed {
		return
	}
	h.closed = true

	for roomID, clients := range h.rooms {
		for c := range clients {
			c.closeSend()
			_ = c.conn.Close()
		}
		delete(h.rooms, roomID)
	}
}
