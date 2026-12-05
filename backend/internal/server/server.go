// Package server exposes the HTTP surface of the polling engine.
package server

import (
	"context"
	"encoding/json"
	"errors"
	"log/slog"
	"net/http"
	"time"

	"github.com/redis/go-redis/v9"

	"livepolling/internal/api"
	"livepolling/internal/config"
	"livepolling/internal/fanout"
	"livepolling/internal/flusher"
	"livepolling/internal/hub"
	"livepolling/internal/store"
)

const (
	pingTimeout = 2 * time.Second
	// subscriptionReadyTimeout bounds how long startup waits for the fan-out
	// Pub/Sub subscription before serving anyway.
	subscriptionReadyTimeout = 5 * time.Second
)

// Server wraps net/http with the shared datastores.
type Server struct {
	http            *http.Server
	store           *store.Store
	hub             *hub.Hub
	fanout          *fanout.Fanout
	flusher         *flusher.Flusher
	shutdownTimeout time.Duration
}

// New builds the server and its routes.
func New(cfg config.Config, st *store.Store) *Server {
	h := hub.New()

	var rdb redis.Cmdable
	var pubsub *redis.Client
	if st != nil {
		rdb = st.Redis
		pubsub = st.Redis
	}

	f := fanout.New(h, pubsub, cfg.BatchInterval)

	var fl *flusher.Flusher
	if st != nil {
		fl = flusher.New(st.Postgres, st.Redis, cfg.FlushInterval)
	}

	s := &Server{
		store:           st,
		hub:             h,
		fanout:          f,
		flusher:         fl,
		shutdownTimeout: cfg.ShutdownTimeout,
	}

	mux := http.NewServeMux()
	mux.HandleFunc("GET /healthz", s.handleHealth)
	mux.Handle("GET /ws/{roomId}", hub.NewHandler(h, rdb, hub.WithRecorder(f)))
	api.New(st).Register(mux)

	s.http = &http.Server{
		Addr:              cfg.Addr,
		Handler:           mux,
		ReadHeaderTimeout: 5 * time.Second,
		ReadTimeout:       15 * time.Second,
		WriteTimeout:      15 * time.Second,
		IdleTimeout:       60 * time.Second,
	}
	return s
}

// Handler returns the root handler, useful for tests.
func (s *Server) Handler() http.Handler { return s.http.Handler }

// Hub returns the websocket connection registry, used by the fan-out and
// flusher components.
func (s *Server) Hub() *hub.Hub { return s.hub }

// Flusher returns the write-behind persistence component.
func (s *Server) Flusher() *flusher.Flusher { return s.flusher }

// Run serves until ctx is cancelled, then shuts down gracefully. The serve
// goroutine always reports exactly once into a buffered channel, so the
// shutdown path can drain it without leaking a goroutine. The fan-out
// publisher and the write-behind flusher run for the whole request and each
// flushes its final batch on exit.
func (s *Server) Run(ctx context.Context) error {
	runCtx, cancel := context.WithCancel(ctx)
	defer cancel()

	fanoutErr := make(chan error, 1)
	go func() { fanoutErr <- s.fanout.Run(runCtx) }()

	flusherErr := make(chan error, 1)
	if s.flusher != nil {
		go func() { flusherErr <- s.flusher.Run(runCtx) }()
	} else {
		flusherErr <- nil
	}

	serveErr := make(chan error, 1)
	// Wait for the Pub/Sub subscription before serving so deltas published by
	// other instances are not missed during startup.
	readyCtx, readyCancel := context.WithTimeout(ctx, subscriptionReadyTimeout)
	readyErr := s.fanout.WaitReady(readyCtx)
	readyCancel()
	if readyErr != nil {
		slog.Warn("fanout subscription not ready before serving", "err", readyErr)
	}

	go func() { serveErr <- s.http.ListenAndServe() }()

	select {
	case err := <-serveErr:
		cancel()
		backgroundErr := errors.Join(<-fanoutErr, <-flusherErr)
		if err == nil || errors.Is(err, http.ErrServerClosed) {
			return backgroundErr
		}
		return errors.Join(err, backgroundErr)
	case <-ctx.Done():
		cancel()
	}

	shutdownCtx, stop := context.WithTimeout(context.Background(), s.shutdownTimeout)
	defer stop()

	shutdownErr := s.http.Shutdown(shutdownCtx)
	if shutdownErr != nil {
		// Graceful shutdown expired; force-close remaining connections.
		_ = s.http.Close()
	}
	// Hijacked websocket connections are not tracked by http.Server.Shutdown,
	// so close them explicitly to let their pumps exit.
	s.hub.Close()

	// ListenAndServe has returned or will return immediately after Close.
	if err := <-serveErr; err != nil && !errors.Is(err, http.ErrServerClosed) {
		shutdownErr = errors.Join(shutdownErr, err)
	}
	shutdownErr = errors.Join(shutdownErr, <-fanoutErr, <-flusherErr)
	return shutdownErr
}

type healthResponse struct {
	Status string `json:"status"`
	Error  string `json:"error,omitempty"`
}

func (s *Server) handleHealth(w http.ResponseWriter, r *http.Request) {
	if s.store == nil {
		writeJSON(w, http.StatusServiceUnavailable, healthResponse{
			Status: "degraded",
			Error:  "datastores are not configured",
		})
		return
	}

	ctx, cancel := context.WithTimeout(r.Context(), pingTimeout)
	defer cancel()

	if err := s.store.Ping(ctx); err != nil {
		slog.Warn("health check failed", "err", err)
		writeJSON(w, http.StatusServiceUnavailable, healthResponse{Status: "degraded", Error: err.Error()})
		return
	}
	writeJSON(w, http.StatusOK, healthResponse{Status: "ok"})
}

func writeJSON(w http.ResponseWriter, status int, payload any) {
	w.Header().Set("Content-Type", "application/json; charset=utf-8")
	w.WriteHeader(status)
	if err := json.NewEncoder(w).Encode(payload); err != nil {
		slog.Error("write json response", "err", err)
	}
}
