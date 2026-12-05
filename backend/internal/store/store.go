// Package store owns the PostgreSQL pool and Redis client.
package store

import (
	"context"
	"errors"
	"fmt"
	"sync"

	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/redis/go-redis/v9"

	"livepolling/internal/config"
)

// Store bundles the two shared datastores. Both clients are safe for
// concurrent use by multiple goroutines.
type Store struct {
	Postgres *pgxpool.Pool
	Redis    *redis.Client

	closeOnce sync.Once
}

// Open connects to PostgreSQL and Redis and verifies both connections.
// On a partial failure every already-opened resource is released.
func Open(ctx context.Context, cfg config.Config) (*Store, error) {
	poolCfg, err := pgxpool.ParseConfig(cfg.DatabaseURL)
	if err != nil {
		return nil, fmt.Errorf("store: parse DATABASE_URL: %w", err)
	}

	pool, err := pgxpool.NewWithConfig(ctx, poolCfg)
	if err != nil {
		return nil, fmt.Errorf("store: connect postgres: %w", err)
	}
	if err := pool.Ping(ctx); err != nil {
		pool.Close()
		return nil, fmt.Errorf("store: ping postgres: %w", err)
	}

	rdb := redis.NewClient(&redis.Options{
		Addr:     cfg.RedisAddr,
		Password: cfg.RedisPassword,
		DB:       cfg.RedisDB,
	})
	if err := rdb.Ping(ctx).Err(); err != nil {
		_ = rdb.Close()
		pool.Close()
		return nil, fmt.Errorf("store: ping redis: %w", err)
	}

	return &Store{Postgres: pool, Redis: rdb}, nil
}

// Ping verifies both backends. The two probes run concurrently; the channel
// is buffered so neither goroutine can block if the caller stops reading.
func (s *Store) Ping(ctx context.Context) error {
	results := make(chan error, 2)
	go func() { results <- s.Postgres.Ping(ctx) }()
	go func() { results <- s.Redis.Ping(ctx).Err() }()

	var errs []error
	for i := 0; i < 2; i++ {
		if err := <-results; err != nil {
			errs = append(errs, err)
		}
	}
	return errors.Join(errs...)
}

// Close releases both clients. It is idempotent and safe to call from defer
// even when startup failed after Open succeeded.
func (s *Store) Close() {
	if s == nil {
		return
	}
	s.closeOnce.Do(func() {
		if s.Redis != nil {
			_ = s.Redis.Close()
		}
		if s.Postgres != nil {
			s.Postgres.Close()
		}
	})
}
