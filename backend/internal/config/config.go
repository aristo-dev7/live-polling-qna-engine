// Package config loads and validates the runtime configuration from the
// environment. Defaults match the local docker-compose stack.
package config

import (
	"fmt"
	"net"
	"os"
	"strconv"
	"strings"
	"time"
)

// Config holds every tunable used by the backend.
type Config struct {
	// Addr is the TCP address the HTTP server listens on, e.g. ":8080".
	Addr string
	// RedisAddr is the host:port of the Redis instance.
	RedisAddr string
	// RedisPassword is optional.
	RedisPassword string
	// RedisDB selects the logical Redis database.
	RedisDB int
	// DatabaseURL is a PostgreSQL connection string.
	DatabaseURL string
	// BatchInterval is the fan-out ticker period.
	BatchInterval time.Duration
	// FlushInterval is the write-behind persistence ticker period.
	FlushInterval time.Duration
	// ShutdownTimeout bounds graceful HTTP shutdown.
	ShutdownTimeout time.Duration
}

// Load reads the configuration from the environment and validates it.
// Empty variables fall back to their defaults; invalid non-empty values are
// reported as an error instead of being silently ignored.
func Load() (Config, error) {
	cfg := Config{
		Addr:            ":" + envString("PORT", "8080"),
		RedisAddr:       envString("REDIS_ADDR", "localhost:6379"),
		RedisPassword:   os.Getenv("REDIS_PASSWORD"),
		DatabaseURL:     envString("DATABASE_URL", "postgres://postgres:postgres@localhost:5432/polling?sslmode=disable"),
		BatchInterval:   100 * time.Millisecond,
		FlushInterval:   2 * time.Second,
		ShutdownTimeout: 10 * time.Second,
	}

	if addr := os.Getenv("HTTP_ADDR"); addr != "" {
		cfg.Addr = addr
	}

	var err error
	if cfg.RedisDB, err = envInt("REDIS_DB", 0); err != nil {
		return Config{}, err
	}
	if cfg.BatchInterval, err = envDuration("BATCH_INTERVAL_MS", cfg.BatchInterval); err != nil {
		return Config{}, err
	}
	if cfg.FlushInterval, err = envDuration("FLUSH_INTERVAL_MS", cfg.FlushInterval); err != nil {
		return Config{}, err
	}
	if cfg.ShutdownTimeout, err = envDuration("SHUTDOWN_TIMEOUT_MS", cfg.ShutdownTimeout); err != nil {
		return Config{}, err
	}

	if err := cfg.validate(); err != nil {
		return Config{}, err
	}
	return cfg, nil
}

func (c Config) validate() error {
	if err := validateHostPort(c.Addr); err != nil {
		return fmt.Errorf("config: invalid listen address %q: %w", c.Addr, err)
	}
	if err := validateHostPort(c.RedisAddr); err != nil {
		return fmt.Errorf("config: invalid REDIS_ADDR %q: %w", c.RedisAddr, err)
	}
	if c.RedisDB < 0 {
		return fmt.Errorf("config: REDIS_DB must be non-negative, got %d", c.RedisDB)
	}
	if strings.TrimSpace(c.DatabaseURL) == "" {
		return fmt.Errorf("config: DATABASE_URL must not be empty")
	}
	if c.BatchInterval <= 0 {
		return fmt.Errorf("config: BATCH_INTERVAL_MS must be positive, got %s", c.BatchInterval)
	}
	if c.FlushInterval <= 0 {
		return fmt.Errorf("config: FLUSH_INTERVAL_MS must be positive, got %s", c.FlushInterval)
	}
	if c.ShutdownTimeout <= 0 {
		return fmt.Errorf("config: SHUTDOWN_TIMEOUT_MS must be positive, got %s", c.ShutdownTimeout)
	}
	return nil
}

func validateHostPort(addr string) error {
	_, port, err := net.SplitHostPort(addr)
	if err != nil {
		return err
	}
	if _, err := net.LookupPort("tcp", port); err != nil {
		return fmt.Errorf("invalid port %q: %w", port, err)
	}
	return nil
}

func envString(key, fallback string) string {
	if value := strings.TrimSpace(os.Getenv(key)); value != "" {
		return value
	}
	return fallback
}

func envInt(key string, fallback int) (int, error) {
	raw, ok := os.LookupEnv(key)
	if !ok || strings.TrimSpace(raw) == "" {
		return fallback, nil
	}
	value, err := strconv.Atoi(strings.TrimSpace(raw))
	if err != nil {
		return 0, fmt.Errorf("config: %s must be an integer: %w", key, err)
	}
	return value, nil
}

func envDuration(key string, fallback time.Duration) (time.Duration, error) {
	ms, err := envInt(key, int(fallback/time.Millisecond))
	if err != nil {
		return 0, err
	}
	return time.Duration(ms) * time.Millisecond, nil
}
