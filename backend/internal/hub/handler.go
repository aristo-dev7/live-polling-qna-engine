package hub

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"net/http"
	"strings"
	"time"
	"unicode"

	"github.com/gorilla/websocket"
	"github.com/redis/go-redis/v9"

	"livepolling/internal/keys"
)

// Message types accepted from websocket clients.
const (
	TypeVote           = "vote"
	TypeUpvoteQuestion = "upvote_question"
)

const (
	// redisTimeout bounds one hot-path write so a stuck Redis cannot pin a
	// connection's read pump forever.
	redisTimeout = 5 * time.Second
	// maxIDLength keeps Redis keys and dirty-set members reasonable.
	maxIDLength = 256
)

// Errors returned by the message handlers.
var (
	ErrUnavailable    = errors.New("hub: redis is not configured")
	ErrInvalidMessage = errors.New("hub: invalid message")
	ErrUnknownType    = errors.New("hub: unknown message type")
)

// InboundMessage is the JSON envelope accepted over the websocket.
//
// Vote:
//
//	{"type":"vote","poll_id":"...","option_id":"..."}
//
// Upvote:
//
//	{"type":"upvote_question","question_id":"..."}
type InboundMessage struct {
	Type       string `json:"type"`
	PollID     string `json:"poll_id"`
	OptionID   string `json:"option_id"`
	QuestionID string `json:"question_id"`

	// Aliases accepted for convenience in addition to the canonical fields.
	ID     string `json:"id"`
	Option string `json:"option"`
}

// Recorder receives successful hot-path mutations so a throttled fan-out can
// coalesce them. Implementations must not block; the write itself has already
// been committed to Redis when these are called.
type Recorder interface {
	RecordVote(roomID, pollID, optionID string)
	RecordUpvote(roomID, questionID string)
}

// HandlerOption customises a Handler.
type HandlerOption func(*Handler)

// WithRecorder attaches a fan-out recorder to the hot write path.
func WithRecorder(rec Recorder) HandlerOption {
	return func(h *Handler) { h.recorder = rec }
}

// Handler owns the websocket upgrade and the hot write path. It performs no
// synchronous PostgreSQL writes: votes and upvotes are applied to Redis and
// the affected IDs are queued in dirty sets for the write-behind flusher.
type Handler struct {
	hub      *Hub
	rdb      redis.Cmdable
	recorder Recorder
}

// NewHandler builds a websocket handler. rdb may be nil in tests that only
// exercise connection management; write attempts then return ErrUnavailable.
func NewHandler(h *Hub, rdb redis.Cmdable, opts ...HandlerOption) *Handler {
	if h == nil {
		h = New()
	}
	handler := &Handler{hub: h, rdb: rdb}
	for _, opt := range opts {
		if opt != nil {
			opt(handler)
		}
	}
	return handler
}

// Hub exposes the underlying connection registry.
func (h *Handler) Hub() *Hub { return h.hub }

var upgrader = websocket.Upgrader{
	ReadBufferSize:  1024,
	WriteBufferSize: 1024,
	// Keep gorilla's default same-origin check: browsers must originate from
	// the same host, while non-browser clients without an Origin header pass.
}

// ServeHTTP upgrades the request and runs the client's read loop. All writes,
// including pings, happen in the client's write pump.
func (h *Handler) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	roomID := roomIDFromRequest(r)
	if err := validateID("room_id", roomID); err != nil {
		http.Error(w, err.Error(), http.StatusBadRequest)
		return
	}

	conn, err := upgrader.Upgrade(w, r, nil)
	if err != nil {
		slog.Debug("websocket upgrade failed", "room", roomID, "err", err)
		return
	}

	c := newClient(h.hub, conn, roomID)
	if !h.hub.register(c) {
		_ = conn.Close()
		return
	}

	go c.writePump()
	h.readPump(c)
}

func roomIDFromRequest(r *http.Request) string {
	if roomID := r.PathValue("roomId"); roomID != "" {
		return roomID
	}
	// Support direct handler use (and mux patterns without a wildcard) by
	// falling back to the first path segment after /ws/.
	rest := strings.TrimPrefix(r.URL.Path, "/ws/")
	if i := strings.IndexByte(rest, '/'); i >= 0 {
		rest = rest[:i]
	}
	return rest
}

func (h *Handler) readPump(c *Client) {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	defer func() {
		h.hub.unregister(c)
		_ = c.conn.Close()
	}()

	c.conn.SetReadLimit(maxMessageSize)
	_ = c.conn.SetReadDeadline(time.Now().Add(pongWait))
	c.conn.SetPongHandler(func(string) error {
		return c.conn.SetReadDeadline(time.Now().Add(pongWait))
	})

	for {
		_, data, err := c.conn.ReadMessage()
		if err != nil {
			if websocket.IsUnexpectedCloseError(err, websocket.CloseNormalClosure, websocket.CloseGoingAway) {
				slog.Debug("websocket read closed", "room", c.roomID, "err", err)
			}
			return
		}

		// Derive the write deadline from the connection context so a client
		// that disconnects mid-message cancels its pending Redis write.
		msgCtx, msgCancel := context.WithTimeout(ctx, redisTimeout)
		err = h.HandleMessage(msgCtx, c.roomID, data)
		msgCancel()
		if err != nil {
			slog.Warn("websocket message rejected", "room", c.roomID, "err", err)
		}
	}
}

// HandleMessage parses and dispatches one client message.
func (h *Handler) HandleMessage(ctx context.Context, roomID string, data []byte) error {
	var msg InboundMessage
	if err := json.Unmarshal(data, &msg); err != nil {
		return fmt.Errorf("%w: %v", ErrInvalidMessage, err)
	}

	switch msg.Type {
	case TypeVote:
		optionID := msg.OptionID
		if optionID == "" {
			optionID = msg.Option
		}
		return h.HandleVote(ctx, roomID, msg.PollID, optionID)
	case TypeUpvoteQuestion, "upvote":
		questionID := msg.QuestionID
		if questionID == "" {
			questionID = msg.ID
		}
		return h.HandleUpvote(ctx, roomID, questionID)
	default:
		return fmt.Errorf("%w: %q", ErrUnknownType, msg.Type)
	}
}

// HandleVote atomically increments one option's counter and marks the poll as
// dirty. The transaction guarantees the counter and the dirty marker are
// observed together by the flusher.
func (h *Handler) HandleVote(ctx context.Context, roomID, pollID, optionID string) error {
	if err := validateID("room_id", roomID); err != nil {
		return err
	}
	if err := validateID("poll_id", pollID); err != nil {
		return err
	}
	if err := validateID("option_id", optionID); err != nil {
		return err
	}
	if h.rdb == nil {
		return ErrUnavailable
	}

	pipe := h.rdb.TxPipeline()
	pipe.HIncrBy(ctx, keys.PollCounts(pollID), optionID, 1)
	pipe.Set(ctx, keys.PollRoom(pollID), roomID, 0)
	pipe.SAdd(ctx, keys.DirtyPolls, pollID)
	if _, err := pipe.Exec(ctx); err != nil {
		return fmt.Errorf("hub: record vote: %w", err)
	}
	if h.recorder != nil {
		h.recorder.RecordVote(roomID, pollID, optionID)
	}
	return nil
}

// HandleUpvote atomically increments a question's upvote counter and marks the
// question as dirty.
func (h *Handler) HandleUpvote(ctx context.Context, roomID, questionID string) error {
	if err := validateID("room_id", roomID); err != nil {
		return err
	}
	if err := validateID("question_id", questionID); err != nil {
		return err
	}
	if h.rdb == nil {
		return ErrUnavailable
	}

	pipe := h.rdb.TxPipeline()
	pipe.HIncrBy(ctx, keys.RoomUpvotes(roomID), questionID, 1)
	pipe.Set(ctx, keys.QuestionRoom(questionID), roomID, 0)
	pipe.SAdd(ctx, keys.DirtyQuestions, questionID)
	if _, err := pipe.Exec(ctx); err != nil {
		return fmt.Errorf("hub: record upvote: %w", err)
	}
	if h.recorder != nil {
		h.recorder.RecordUpvote(roomID, questionID)
	}
	return nil
}

func validateID(field, value string) error {
	if value == "" {
		return fmt.Errorf("%w: %s must not be empty", ErrInvalidMessage, field)
	}
	if len(value) > maxIDLength {
		return fmt.Errorf("%w: %s exceeds %d bytes", ErrInvalidMessage, field, maxIDLength)
	}
	for _, r := range value {
		if unicode.IsSpace(r) || unicode.IsControl(r) {
			return fmt.Errorf("%w: %s contains whitespace or control characters", ErrInvalidMessage, field)
		}
	}
	return nil
}
