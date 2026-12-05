// Package fanout coalesces hot-path vote and upvote deltas and fans them out
// to websocket clients.
//
// Deltas are accumulated in memory and flushed on a short ticker. Every batch
// is published to the room's Redis Pub/Sub channel so other server instances
// can fan it out, and delivered directly to the local clients of the room. The
// hot path only appends to an in-memory map, so a slow subscriber or an
// unavailable Redis never blocks a websocket read pump.
package fanout

import (
	"context"
	"crypto/rand"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"sync"
	"time"

	"github.com/redis/go-redis/v9"

	"livepolling/internal/hub"
	"livepolling/internal/keys"
)

const (
	// DefaultInterval is the coalescing window used when the configured
	// interval is not positive.
	DefaultInterval = 100 * time.Millisecond
	// publishTimeout bounds one Redis publish.
	publishTimeout = 2 * time.Second
	// MessageType is the envelope type sent to websocket clients.
	MessageType = "delta"
	// maxPendingRooms bounds the retry buffer so a long Redis outage cannot
	// grow the pending accumulator without limit.
	maxPendingRooms = 1024
)

// ErrAlreadyRunning is returned when Run is called twice on one Fanout.
var ErrAlreadyRunning = errors.New("fanout: already running")

// Delta is one coalesced batch of vote and upvote increments for a room.
//
// Polls maps poll ID -> option ID -> vote increment. Questions maps question
// ID -> upvote increment. Origin identifies the publishing server instance and
// is used to suppress echo of locally published batches.
type Delta struct {
	Type      string                      `json:"type"`
	RoomID    string                      `json:"room_id"`
	Polls     map[string]map[string]int64 `json:"polls,omitempty"`
	Questions map[string]int64            `json:"questions,omitempty"`
	Timestamp int64                       `json:"ts"`
	Origin    string                      `json:"origin,omitempty"`
}

// pendingDelta is the mutable accumulator for one room. It is only accessed
// while Fanout.mu is held.
type pendingDelta struct {
	polls     map[string]map[string]int64
	questions map[string]int64
}

// Fanout batches deltas per room and broadcasts them to local clients.
type Fanout struct {
	hub      *hub.Hub
	rdb      *redis.Client
	interval time.Duration
	origin   string
	logger   *slog.Logger

	mu      sync.Mutex
	pending map[string]*pendingDelta
	running bool

	subReady chan struct{}
	subOnce  sync.Once
}

// New builds a fan-out publisher. rdb may be nil, in which case batches are
// only broadcast to local clients and no Pub/Sub subscription is started.
func New(h *hub.Hub, rdb *redis.Client, interval time.Duration) *Fanout {
	if h == nil {
		h = hub.New()
	}
	if interval <= 0 {
		interval = DefaultInterval
	}
	return &Fanout{
		hub:      h,
		rdb:      rdb,
		interval: interval,
		origin:   newOrigin(),
		logger:   slog.Default(),
		pending:  make(map[string]*pendingDelta),
		subReady: make(chan struct{}),
	}
}

// RecordVote accumulates one vote for the next batch.
func (f *Fanout) RecordVote(roomID, pollID, optionID string) {
	if roomID == "" || pollID == "" || optionID == "" {
		return
	}

	f.mu.Lock()
	defer f.mu.Unlock()

	d := f.pending[roomID]
	if d == nil {
		d = &pendingDelta{
			polls:     make(map[string]map[string]int64),
			questions: make(map[string]int64),
		}
		f.pending[roomID] = d
	}
	counts := d.polls[pollID]
	if counts == nil {
		counts = make(map[string]int64)
		d.polls[pollID] = counts
	}
	counts[optionID]++
}

// RecordUpvote accumulates one question upvote for the next batch.
func (f *Fanout) RecordUpvote(roomID, questionID string) {
	if roomID == "" || questionID == "" {
		return
	}

	f.mu.Lock()
	defer f.mu.Unlock()

	d := f.pending[roomID]
	if d == nil {
		d = &pendingDelta{
			polls:     make(map[string]map[string]int64),
			questions: make(map[string]int64),
		}
		f.pending[roomID] = d
	}
	d.questions[questionID]++
}

// Run starts the coalescing ticker and Pub/Sub subscription and blocks until
// ctx is cancelled. Pending deltas are flushed once more before it returns.
func (f *Fanout) Run(ctx context.Context) error {
	f.mu.Lock()
	if f.running {
		f.mu.Unlock()
		return ErrAlreadyRunning
	}
	f.running = true
	f.mu.Unlock()

	runCtx, cancel := context.WithCancel(ctx)
	defer cancel()

	var wg sync.WaitGroup
	wg.Add(1)
	go func() {
		defer wg.Done()
		f.tickLoop(runCtx)
	}()

	if f.rdb == nil {
		f.subOnce.Do(func() { close(f.subReady) })
	} else {
		wg.Add(1)
		go func() {
			defer wg.Done()
			f.subscribeLoop(runCtx)
		}()
	}

	<-runCtx.Done()
	cancel()
	wg.Wait()

	// Flush whatever was recorded after the last tick so shutdown does not
	// silently drop committed deltas.
	flushCtx, flushCancel := context.WithTimeout(context.Background(), publishTimeout)
	f.flush(flushCtx)
	flushCancel()

	f.mu.Lock()
	f.running = false
	f.mu.Unlock()
	return nil
}

func (f *Fanout) tickLoop(ctx context.Context) {
	ticker := time.NewTicker(f.interval)
	defer ticker.Stop()

	for {
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
			f.flush(ctx)
		}
	}
}

// flush swaps the pending batches under the lock and publishes each room's
// batch. Deltas recorded during the flush are left for the next tick.
func (f *Fanout) flush(ctx context.Context) {
	f.mu.Lock()
	if len(f.pending) == 0 {
		f.mu.Unlock()
		return
	}
	pending := f.pending
	f.pending = make(map[string]*pendingDelta)
	f.mu.Unlock()

	for roomID, d := range pending {
		delta := Delta{
			Type:      MessageType,
			RoomID:    roomID,
			Polls:     d.polls,
			Questions: d.questions,
			Timestamp: time.Now().UnixMilli(),
			Origin:    f.origin,
		}
		payload, err := json.Marshal(delta)
		if err != nil {
			f.logger.Error("fanout: marshal delta", "room", roomID, "err", err)
			continue
		}

		if f.rdb != nil {
			pubCtx, cancel := context.WithTimeout(ctx, publishTimeout)
			err := f.rdb.Publish(pubCtx, keys.DeltaChannel(roomID), payload).Err()
			cancel()
			if err != nil {
				f.logger.Warn("fanout: publish delta", "room", roomID, "err", err)
				// Retry on the next tick instead of dropping the batch. The
				// local broadcast is skipped too, otherwise the retried batch
				// would be counted twice by local clients.
				f.requeue(roomID, d)
				continue
			}
		}

		f.hub.Broadcast(roomID, payload)
	}
}

// requeue merges a batch that could not be published back into the pending
// accumulator so the next tick retries it.
func (f *Fanout) requeue(roomID string, d *pendingDelta) {
	f.mu.Lock()
	defer f.mu.Unlock()

	current := f.pending[roomID]
	if current == nil {
		if len(f.pending) >= maxPendingRooms {
			f.logger.Error("fanout: pending room limit reached, dropping delta", "room", roomID)
			return
		}
		f.pending[roomID] = d
		return
	}
	for pollID, options := range d.polls {
		dest := current.polls[pollID]
		if dest == nil {
			dest = make(map[string]int64, len(options))
			current.polls[pollID] = dest
		}
		for optionID, count := range options {
			dest[optionID] += count
		}
	}
	for questionID, count := range d.questions {
		current.questions[questionID] += count
	}
}

// WaitReady blocks until the Pub/Sub subscription is established so the server
// does not start serving before remote deltas can be received.
func (f *Fanout) WaitReady(ctx context.Context) error {
	select {
	case <-f.subReady:
		return nil
	case <-ctx.Done():
		return ctx.Err()
	}
}

// subscribeLoop listens for deltas published by every server instance. The
// go-redis PubSub reconnects internally, so the loop only exits with the
// context or a closed channel.
func (f *Fanout) subscribeLoop(ctx context.Context) {
	ps := f.rdb.PSubscribe(ctx, keys.DeltaPattern)
	defer func() { _ = ps.Close() }()

	if err := ps.Ping(ctx); err != nil && ctx.Err() == nil {
		f.logger.Warn("fanout: subscribe", "err", err)
	}
	f.subOnce.Do(func() { close(f.subReady) })

	ch := ps.Channel()
	for {
		select {
		case <-ctx.Done():
			return
		case msg, ok := <-ch:
			if !ok {
				return
			}
			f.handleRemote(msg.Payload)
		}
	}
}

// handleRemote broadcasts a delta published by another instance. Batches from
// this instance were already broadcast directly and are ignored.
func (f *Fanout) handleRemote(payload string) {
	var delta Delta
	if err := json.Unmarshal([]byte(payload), &delta); err != nil {
		f.logger.Warn("fanout: decode remote delta", "err", err)
		return
	}
	if delta.RoomID == "" || delta.Origin == f.origin {
		return
	}
	f.hub.Broadcast(delta.RoomID, []byte(payload))
}

func newOrigin() string {
	var buf [8]byte
	if _, err := rand.Read(buf[:]); err == nil {
		return hex.EncodeToString(buf[:])
	}
	return fmt.Sprintf("instance-%d", time.Now().UnixNano())
}
