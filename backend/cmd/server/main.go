// Command server runs the live polling engine HTTP service.
package main

import (
	"context"
	"log/slog"
	"os"
	"os/signal"
	"syscall"
	"time"

	"livepolling/internal/config"
	"livepolling/internal/server"
	"livepolling/internal/store"
)

const startupTimeout = 15 * time.Second

func main() {
	if err := run(); err != nil {
		slog.Error("server exited with error", "err", err)
		os.Exit(1)
	}
}

func run() error {
	cfg, err := config.Load()
	if err != nil {
		return err
	}

	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()

	startupCtx, cancel := context.WithTimeout(ctx, startupTimeout)
	st, err := store.Open(startupCtx, cfg)
	cancel()
	if err != nil {
		return err
	}
	defer st.Close()

	srv := server.New(cfg, st)
	slog.Info("live polling engine listening", "addr", cfg.Addr)
	return srv.Run(ctx)
}
