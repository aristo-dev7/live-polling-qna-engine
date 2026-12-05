package config

import (
	"strings"
	"testing"
	"time"
)

func TestLoadDefaults(t *testing.T) {
	// Clear every variable Load consults so the test is hermetic.
	for _, key := range []string{
		"PORT", "HTTP_ADDR", "REDIS_ADDR", "REDIS_PASSWORD", "REDIS_DB",
		"DATABASE_URL", "BATCH_INTERVAL_MS", "FLUSH_INTERVAL_MS", "SHUTDOWN_TIMEOUT_MS",
	} {
		t.Setenv(key, "")
	}

	cfg, err := Load()
	if err != nil {
		t.Fatalf("Load() error = %v", err)
	}
	if cfg.Addr != ":8080" {
		t.Errorf("Addr = %q, want %q", cfg.Addr, ":8080")
	}
	if cfg.RedisAddr != "localhost:6379" {
		t.Errorf("RedisAddr = %q", cfg.RedisAddr)
	}
	if cfg.BatchInterval != 100*time.Millisecond {
		t.Errorf("BatchInterval = %s", cfg.BatchInterval)
	}
	if cfg.FlushInterval != 2*time.Second {
		t.Errorf("FlushInterval = %s", cfg.FlushInterval)
	}
}

func TestLoadOverrides(t *testing.T) {
	t.Setenv("PORT", "9090")
	t.Setenv("REDIS_ADDR", "127.0.0.1:6380")
	t.Setenv("REDIS_DB", "3")
	t.Setenv("BATCH_INTERVAL_MS", "250")
	t.Setenv("FLUSH_INTERVAL_MS", "5000")

	cfg, err := Load()
	if err != nil {
		t.Fatalf("Load() error = %v", err)
	}
	if cfg.Addr != ":9090" {
		t.Errorf("Addr = %q", cfg.Addr)
	}
	if cfg.RedisAddr != "127.0.0.1:6380" {
		t.Errorf("RedisAddr = %q", cfg.RedisAddr)
	}
	if cfg.RedisDB != 3 {
		t.Errorf("RedisDB = %d", cfg.RedisDB)
	}
	if cfg.BatchInterval != 250*time.Millisecond {
		t.Errorf("BatchInterval = %s", cfg.BatchInterval)
	}
	if cfg.FlushInterval != 5*time.Second {
		t.Errorf("FlushInterval = %s", cfg.FlushInterval)
	}
}

func TestLoadRejectsInvalidValues(t *testing.T) {
	tests := []struct {
		name string
		key  string
		val  string
		want string
	}{
		{name: "bad port", key: "PORT", val: "not-a-port", want: "listen address"},
		{name: "bad redis addr", key: "REDIS_ADDR", val: "localhost", want: "REDIS_ADDR"},
		{name: "negative db", key: "REDIS_DB", val: "-1", want: "REDIS_DB"},
		{name: "zero batch", key: "BATCH_INTERVAL_MS", val: "0", want: "BATCH_INTERVAL_MS"},
		{name: "bad flush", key: "FLUSH_INTERVAL_MS", val: "soon", want: "FLUSH_INTERVAL_MS"},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Setenv(tt.key, tt.val)
			_, err := Load()
			if err == nil {
				t.Fatalf("Load() succeeded, want error containing %q", tt.want)
			}
			if !strings.Contains(err.Error(), tt.want) {
				t.Errorf("error = %v, want substring %q", err, tt.want)
			}
		})
	}
}
