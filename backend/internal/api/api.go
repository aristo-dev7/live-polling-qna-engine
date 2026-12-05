// Package api exposes the HTTP control plane for the polling engine.
//
// The websocket hot path stays untouched: this package only creates rooms,
// polls and questions in PostgreSQL, and reads a merged view of PostgreSQL
// metadata (titles, labels, bodies) plus live Redis counters for state/export.
package api

import (
	"context"
	"crypto/rand"
	"encoding/csv"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"net/http"
	"sort"
	"strconv"
	"strings"
	"time"
	"unicode"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"
	"github.com/redis/go-redis/v9"

	"livepolling/internal/keys"
	"livepolling/internal/store"
)

const (
	// requestTimeout bounds one control-plane request.
	requestTimeout = 5 * time.Second
	// maxBodyBytes caps inbound JSON bodies.
	maxBodyBytes = 1 << 20
	// maxIDLength mirrors the websocket hot-path limit.
	maxIDLength = 256
	// maxTitleLength keeps room titles display-friendly.
	maxTitleLength = 200
)

// ErrRoomNotFound is returned when a room does not exist in PostgreSQL.
var ErrRoomNotFound = errors.New("api: room not found")

// Room is the control-plane view of a room.
type Room struct {
	ID    string `json:"id"`
	Title string `json:"title"`
}

// Option is one poll option with its current vote total.
type Option struct {
	ID       string `json:"id"`
	Label    string `json:"label"`
	Position int    `json:"position"`
	Votes    int64  `json:"votes"`
}

// Poll is a poll and its options.
type Poll struct {
	ID       string   `json:"id"`
	Question string   `json:"question"`
	Closed   bool     `json:"closed"`
	Options  []Option `json:"options"`
}

// Question is one Q&A entry.
type Question struct {
	ID      string `json:"id"`
	Body    string `json:"body"`
	Author  string `json:"author"`
	Upvotes int64  `json:"upvotes"`
}

// RoomState is the merged snapshot returned by GET state.
type RoomState struct {
	Room      Room       `json:"room"`
	Polls     []Poll     `json:"polls"`
	Questions []Question `json:"questions"`
}

// API serves the REST control plane.
type API struct {
	store *store.Store
}

// New builds an API over the shared datastores. store may be nil in tests; the
// handlers then report 503.
func New(st *store.Store) *API { return &API{store: st} }

// Register installs the control-plane routes on mux.
func (a *API) Register(mux *http.ServeMux) {
	mux.HandleFunc("POST /api/rooms", a.handleCreateRoom)
	mux.HandleFunc("POST /api/rooms/{roomId}/polls", a.handleCreatePoll)
	mux.HandleFunc("POST /api/rooms/{roomId}/questions", a.handleCreateQuestion)
	mux.HandleFunc("GET /api/rooms/{roomId}/state", a.handleGetState)
	mux.HandleFunc("GET /api/rooms/{roomId}/export.csv", a.handleExportCSV)
}

func (a *API) handleCreateRoom(w http.ResponseWriter, r *http.Request) {
	if !a.available(w) {
		return
	}

	var req struct {
		ID    string `json:"id"`
		Title string `json:"title"`
	}
	if err := decodeJSON(r, &req); err != nil {
		writeError(w, http.StatusBadRequest, err.Error())
		return
	}

	title := strings.TrimSpace(req.Title)
	if title == "" {
		title = "Untitled room"
	}
	if len(title) > maxTitleLength {
		writeError(w, http.StatusBadRequest, fmt.Sprintf("title exceeds %d bytes", maxTitleLength))
		return
	}

	id := strings.TrimSpace(req.ID)
	if id == "" {
		id = newID("room")
	}
	if err := validateID("room_id", id); err != nil {
		writeError(w, http.StatusBadRequest, err.Error())
		return
	}

	ctx, cancel := context.WithTimeout(r.Context(), requestTimeout)
	defer cancel()

	_, err := a.store.Postgres.Exec(ctx,
		`INSERT INTO rooms (id, title) VALUES ($1, $2)`, id, title)
	if err != nil {
		if isUniqueViolation(err) {
			writeError(w, http.StatusConflict, "room already exists")
			return
		}
		writeServerError(w, "create room", err)
		return
	}

	writeJSON(w, http.StatusCreated, Room{ID: id, Title: title})
}

func (a *API) handleCreatePoll(w http.ResponseWriter, r *http.Request) {
	if !a.available(w) {
		return
	}
	roomID := r.PathValue("roomId")
	if err := validateID("room_id", roomID); err != nil {
		writeError(w, http.StatusBadRequest, err.Error())
		return
	}

	var req struct {
		Question string `json:"question"`
		Options  []struct {
			ID    string `json:"id"`
			Label string `json:"label"`
		} `json:"options"`
	}
	if err := decodeJSON(r, &req); err != nil {
		writeError(w, http.StatusBadRequest, err.Error())
		return
	}

	question := strings.TrimSpace(req.Question)
	if question == "" {
		writeError(w, http.StatusBadRequest, "question must not be empty")
		return
	}
	if len(req.Options) == 0 {
		writeError(w, http.StatusBadRequest, "at least one option is required")
		return
	}

	poll := Poll{
		ID:       newID("poll"),
		Question: question,
		Options:  make([]Option, 0, len(req.Options)),
	}
	labels := make([]string, len(req.Options))
	for i, raw := range req.Options {
		optionID := strings.TrimSpace(raw.ID)
		if optionID == "" {
			optionID = newID("opt")
		}
		if err := validateID("option_id", optionID); err != nil {
			writeError(w, http.StatusBadRequest, err.Error())
			return
		}
		label := strings.TrimSpace(raw.Label)
		if label == "" {
			label = fmt.Sprintf("Option %d", i+1)
		}
		poll.Options = append(poll.Options, Option{ID: optionID, Label: label, Position: i})
		labels[i] = label
	}

	ctx, cancel := context.WithTimeout(r.Context(), requestTimeout)
	defer cancel()

	tx, err := a.store.Postgres.Begin(ctx)
	if err != nil {
		writeServerError(w, "begin poll transaction", err)
		return
	}
	defer func() { _ = tx.Rollback(ctx) }()

	if _, err := tx.Exec(ctx,
		`INSERT INTO polls (id, room_id, question) VALUES ($1, $2, $3)`,
		poll.ID, roomID, poll.Question); err != nil {
		if isForeignKeyViolation(err) {
			writeError(w, http.StatusNotFound, "room not found")
			return
		}
		if isUniqueViolation(err) {
			writeError(w, http.StatusConflict, "poll already exists")
			return
		}
		writeServerError(w, "create poll", err)
		return
	}

	for i, option := range poll.Options {
		if _, err := tx.Exec(ctx,
			`INSERT INTO poll_options (id, poll_id, position, label, votes) VALUES ($1, $2, $3, $4, 0)`,
			option.ID, poll.ID, i, labels[i]); err != nil {
			if isUniqueViolation(err) {
				writeError(w, http.StatusConflict, "option id already exists")
				return
			}
			writeServerError(w, "create poll option", err)
			return
		}
	}

	if err := tx.Commit(ctx); err != nil {
		writeServerError(w, "commit poll", err)
		return
	}

	writeJSON(w, http.StatusCreated, poll)
}

func (a *API) handleCreateQuestion(w http.ResponseWriter, r *http.Request) {
	if !a.available(w) {
		return
	}
	roomID := r.PathValue("roomId")
	if err := validateID("room_id", roomID); err != nil {
		writeError(w, http.StatusBadRequest, err.Error())
		return
	}

	var req struct {
		Body   string `json:"body"`
		Author string `json:"author"`
	}
	if err := decodeJSON(r, &req); err != nil {
		writeError(w, http.StatusBadRequest, err.Error())
		return
	}

	body := strings.TrimSpace(req.Body)
	if body == "" {
		writeError(w, http.StatusBadRequest, "body must not be empty")
		return
	}
	author := strings.TrimSpace(req.Author)
	if author == "" {
		author = "anonymous"
	}

	question := Question{
		ID:     newID("q"),
		Body:   body,
		Author: author,
	}

	ctx, cancel := context.WithTimeout(r.Context(), requestTimeout)
	defer cancel()

	_, err := a.store.Postgres.Exec(ctx,
		`INSERT INTO questions (id, room_id, body, author, upvotes) VALUES ($1, $2, $3, $4, 0)`,
		question.ID, roomID, question.Body, question.Author)
	if err != nil {
		if isForeignKeyViolation(err) {
			writeError(w, http.StatusNotFound, "room not found")
			return
		}
		if isUniqueViolation(err) {
			writeError(w, http.StatusConflict, "question already exists")
			return
		}
		writeServerError(w, "create question", err)
		return
	}

	writeJSON(w, http.StatusCreated, question)
}

func (a *API) handleGetState(w http.ResponseWriter, r *http.Request) {
	if !a.available(w) {
		return
	}

	ctx, cancel := context.WithTimeout(r.Context(), requestTimeout)
	defer cancel()

	state, err := a.loadState(ctx, r.PathValue("roomId"))
	if errors.Is(err, ErrRoomNotFound) {
		writeError(w, http.StatusNotFound, "room not found")
		return
	}
	if err != nil {
		writeServerError(w, "load room state", err)
		return
	}

	writeJSON(w, http.StatusOK, state)
}

func (a *API) handleExportCSV(w http.ResponseWriter, r *http.Request) {
	if !a.available(w) {
		return
	}

	ctx, cancel := context.WithTimeout(r.Context(), requestTimeout)
	defer cancel()

	state, err := a.loadState(ctx, r.PathValue("roomId"))
	if errors.Is(err, ErrRoomNotFound) {
		writeError(w, http.StatusNotFound, "room not found")
		return
	}
	if err != nil {
		writeServerError(w, "load room state", err)
		return
	}

	w.Header().Set("Content-Type", "text/csv; charset=utf-8")
	w.Header().Set("Content-Disposition",
		fmt.Sprintf("attachment; filename=%q", "room-"+sanitizeFilename(state.Room.ID)+".csv"))

	cw := csv.NewWriter(w)
	defer cw.Flush()

	_ = cw.Write([]string{
		"kind", "room_id", "room_title",
		"poll_id", "poll_question", "option_id", "option_label", "votes",
		"question_id", "question_body", "author", "upvotes",
	})
	for _, poll := range state.Polls {
		for _, option := range poll.Options {
			_ = cw.Write([]string{
				"option", state.Room.ID, state.Room.Title,
				poll.ID, poll.Question, option.ID, option.Label, strconv.FormatInt(option.Votes, 10),
				"", "", "", "",
			})
		}
	}
	for _, question := range state.Questions {
		_ = cw.Write([]string{
			"question", state.Room.ID, state.Room.Title,
			"", "", "", "", "",
			question.ID, question.Body, question.Author, strconv.FormatInt(question.Upvotes, 10),
		})
	}
}

// loadState reads the room's PostgreSQL metadata and overlays live Redis
// counters. Redis holds the authoritative totals while a flush is pending, so
// the larger of the two values wins.
func (a *API) loadState(ctx context.Context, roomID string) (*RoomState, error) {
	if err := validateID("room_id", roomID); err != nil {
		return nil, ErrRoomNotFound
	}

	var room Room
	err := a.store.Postgres.QueryRow(ctx,
		`SELECT id, title FROM rooms WHERE id = $1`, roomID).Scan(&room.ID, &room.Title)
	if errors.Is(err, pgx.ErrNoRows) {
		return nil, ErrRoomNotFound
	}
	if err != nil {
		return nil, fmt.Errorf("api: load room: %w", err)
	}

	state := &RoomState{Room: room, Polls: []Poll{}, Questions: []Question{}}
	if err := a.loadPolls(ctx, roomID, state); err != nil {
		return nil, err
	}
	if err := a.loadQuestions(ctx, roomID, state); err != nil {
		return nil, err
	}
	if err := a.overlayRedis(ctx, roomID, state); err != nil {
		// Live counters are best-effort: PostgreSQL still has the last flush.
		slog.Warn("api: overlay live counters", "room", roomID, "err", err)
	}

	sort.SliceStable(state.Questions, func(i, j int) bool {
		if state.Questions[i].Upvotes != state.Questions[j].Upvotes {
			return state.Questions[i].Upvotes > state.Questions[j].Upvotes
		}
		return state.Questions[i].ID < state.Questions[j].ID
	})
	return state, nil
}

func (a *API) loadPolls(ctx context.Context, roomID string, state *RoomState) error {
	rows, err := a.store.Postgres.Query(ctx, `
		SELECT p.id, p.question, p.closed,
		       po.id, po.position, po.label, po.votes
		FROM polls p
		LEFT JOIN poll_options po ON po.poll_id = p.id
		WHERE p.room_id = $1
		ORDER BY p.created_at, p.id, po.position, po.id`, roomID)
	if err != nil {
		return fmt.Errorf("api: load polls: %w", err)
	}
	defer rows.Close()

	index := make(map[string]int)
	for rows.Next() {
		var (
			pollID   string
			question string
			closed   bool
			optionID *string
			position *int32
			label    *string
			votes    *int64
		)
		if err := rows.Scan(&pollID, &question, &closed, &optionID, &position, &label, &votes); err != nil {
			return fmt.Errorf("api: scan poll: %w", err)
		}

		idx, ok := index[pollID]
		if !ok {
			state.Polls = append(state.Polls, Poll{ID: pollID, Question: question, Closed: closed, Options: []Option{}})
			idx = len(state.Polls) - 1
			index[pollID] = idx
		}
		if optionID != nil {
			state.Polls[idx].Options = append(state.Polls[idx].Options, Option{
				ID:       *optionID,
				Label:    derefString(label),
				Position: int(derefInt32(position)),
				Votes:    derefInt64(votes),
			})
		}
	}
	return rows.Err()
}

func (a *API) loadQuestions(ctx context.Context, roomID string, state *RoomState) error {
	rows, err := a.store.Postgres.Query(ctx, `
		SELECT id, body, author, upvotes
		FROM questions
		WHERE room_id = $1
		ORDER BY upvotes DESC, created_at`, roomID)
	if err != nil {
		return fmt.Errorf("api: load questions: %w", err)
	}
	defer rows.Close()

	for rows.Next() {
		var question Question
		if err := rows.Scan(&question.ID, &question.Body, &question.Author, &question.Upvotes); err != nil {
			return fmt.Errorf("api: scan question: %w", err)
		}
		state.Questions = append(state.Questions, question)
	}
	return rows.Err()
}

func (a *API) overlayRedis(ctx context.Context, roomID string, state *RoomState) error {
	if a.store.Redis == nil {
		return nil
	}

	pipe := a.store.Redis.Pipeline()
	pollCounts := make(map[string]*redis.MapStringStringCmd, len(state.Polls))
	for _, poll := range state.Polls {
		pollCounts[poll.ID] = pipe.HGetAll(ctx, keys.PollCounts(poll.ID))
	}
	questionCounts := pipe.HGetAll(ctx, keys.RoomUpvotes(roomID))
	if _, err := pipe.Exec(ctx); err != nil && !errors.Is(err, redis.Nil) {
		return err
	}

	for i := range state.Polls {
		counts, err := pollCounts[state.Polls[i].ID].Result()
		if err != nil && !errors.Is(err, redis.Nil) {
			continue
		}
		state.Polls[i].Options = mergeOptions(state.Polls[i].Options, counts)
	}

	counts, err := questionCounts.Result()
	if err == nil || errors.Is(err, redis.Nil) {
		state.Questions = mergeQuestions(state.Questions, counts)
	}
	return nil
}

func mergeOptions(options []Option, counts map[string]string) []Option {
	seen := make(map[string]struct{}, len(options))
	for i := range options {
		seen[options[i].ID] = struct{}{}
		if raw, ok := counts[options[i].ID]; ok {
			if votes, err := strconv.ParseInt(raw, 10, 64); err == nil && votes > options[i].Votes {
				options[i].Votes = votes
			}
		}
	}
	for id, raw := range counts {
		if _, ok := seen[id]; ok {
			continue
		}
		votes, err := strconv.ParseInt(raw, 10, 64)
		if err != nil {
			continue
		}
		options = append(options, Option{ID: id, Position: len(options), Votes: votes})
	}
	return options
}

func mergeQuestions(questions []Question, counts map[string]string) []Question {
	seen := make(map[string]struct{}, len(questions))
	for i := range questions {
		seen[questions[i].ID] = struct{}{}
		if raw, ok := counts[questions[i].ID]; ok {
			if upvotes, err := strconv.ParseInt(raw, 10, 64); err == nil && upvotes > questions[i].Upvotes {
				questions[i].Upvotes = upvotes
			}
		}
	}
	for id, raw := range counts {
		if _, ok := seen[id]; ok {
			continue
		}
		upvotes, err := strconv.ParseInt(raw, 10, 64)
		if err != nil {
			continue
		}
		questions = append(questions, Question{ID: id, Author: "anonymous", Upvotes: upvotes})
	}
	return questions
}

func (a *API) available(w http.ResponseWriter) bool {
	if a.store == nil || a.store.Postgres == nil {
		writeError(w, http.StatusServiceUnavailable, "datastores are not configured")
		return false
	}
	return true
}

func decodeJSON(r *http.Request, dst any) error {
	decoder := json.NewDecoder(io.LimitReader(r.Body, maxBodyBytes))
	decoder.DisallowUnknownFields()
	if err := decoder.Decode(dst); err != nil {
		return fmt.Errorf("invalid JSON body: %w", err)
	}
	if decoder.More() {
		return errors.New("invalid JSON body: unexpected trailing data")
	}
	return nil
}

func writeJSON(w http.ResponseWriter, status int, payload any) {
	w.Header().Set("Content-Type", "application/json; charset=utf-8")
	w.WriteHeader(status)
	if err := json.NewEncoder(w).Encode(payload); err != nil {
		slog.Error("api: write json response", "err", err)
	}
}

type errorResponse struct {
	Error string `json:"error"`
}

func writeError(w http.ResponseWriter, status int, message string) {
	writeJSON(w, status, errorResponse{Error: message})
}

func writeServerError(w http.ResponseWriter, action string, err error) {
	slog.Error("api: "+action, "err", err)
	writeError(w, http.StatusInternalServerError, action+" failed")
}

func newID(prefix string) string {
	var buf [8]byte
	if _, err := rand.Read(buf[:]); err != nil {
		return fmt.Sprintf("%s-%d", prefix, time.Now().UnixNano())
	}
	return prefix + "-" + hex.EncodeToString(buf[:])
}

func validateID(field, value string) error {
	if value == "" {
		return fmt.Errorf("%s must not be empty", field)
	}
	if len(value) > maxIDLength {
		return fmt.Errorf("%s exceeds %d bytes", field, maxIDLength)
	}
	for _, r := range value {
		if unicode.IsSpace(r) || unicode.IsControl(r) {
			return fmt.Errorf("%s contains whitespace or control characters", field)
		}
	}
	return nil
}

func sanitizeFilename(value string) string {
	var b strings.Builder
	for _, r := range value {
		switch {
		case r >= 'a' && r <= 'z', r >= 'A' && r <= 'Z', r >= '0' && r <= '9', r == '-', r == '_':
			b.WriteRune(r)
		default:
			b.WriteByte('_')
		}
	}
	if b.Len() == 0 {
		return "room"
	}
	return b.String()
}

func isUniqueViolation(err error) bool {
	var pgErr *pgconn.PgError
	return errors.As(err, &pgErr) && pgErr.Code == "23505"
}

func isForeignKeyViolation(err error) bool {
	var pgErr *pgconn.PgError
	return errors.As(err, &pgErr) && pgErr.Code == "23503"
}

func derefString(value *string) string {
	if value == nil {
		return ""
	}
	return *value
}

func derefInt32(value *int32) int32 {
	if value == nil {
		return 0
	}
	return *value
}

func derefInt64(value *int64) int64 {
	if value == nil {
		return 0
	}
	return *value
}
