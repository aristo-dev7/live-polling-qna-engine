package hub

import (
	"sync"
	"time"

	"github.com/gorilla/websocket"
)

const (
	// writeWait bounds every individual frame write.
	writeWait = 10 * time.Second
	// pongWait is how long the server tolerates silence before dropping a
	// connection. Clients answer server pings automatically.
	pongWait = 60 * time.Second
	// pingPeriod must be shorter than pongWait.
	pingPeriod = (pongWait * 9) / 10
	// maxMessageSize caps inbound frames to protect the process.
	maxMessageSize = 8 << 10
	// sendBuffer absorbs short bursts before the hub starts dropping frames
	// for a slow consumer.
	sendBuffer = 128
)

// Client is a single websocket connection joined to one room.
//
// Only the write pump touches conn for writes; the read pump only reads. That
// keeps gorilla/websocket's one-reader/one-writer contract intact.
type Client struct {
	hub    *Hub
	conn   *websocket.Conn
	roomID string
	send   chan []byte

	closeOnce sync.Once
}

func newClient(h *Hub, conn *websocket.Conn, roomID string) *Client {
	return &Client{
		hub:    h,
		conn:   conn,
		roomID: roomID,
		send:   make(chan []byte, sendBuffer),
	}
}

// RoomID returns the room the client is attached to.
func (c *Client) RoomID() string { return c.roomID }

func (c *Client) closeSend() {
	c.closeOnce.Do(func() { close(c.send) })
}

// writePump serialises all writes to the connection. It exits when the hub
// closes the send channel or the connection fails, and tears the client down
// so the read pump is unblocked.
func (c *Client) writePump() {
	ticker := time.NewTicker(pingPeriod)
	defer ticker.Stop()

	for {
		select {
		case payload, ok := <-c.send:
			_ = c.conn.SetWriteDeadline(time.Now().Add(writeWait))
			if !ok {
				_ = c.conn.WriteMessage(websocket.CloseMessage, nil)
				return
			}
			if err := c.conn.WriteMessage(websocket.TextMessage, payload); err != nil {
				c.hub.unregister(c)
				_ = c.conn.Close()
				return
			}
		case <-ticker.C:
			_ = c.conn.SetWriteDeadline(time.Now().Add(writeWait))
			if err := c.conn.WriteMessage(websocket.PingMessage, nil); err != nil {
				c.hub.unregister(c)
				_ = c.conn.Close()
				return
			}
		}
	}
}
