package main

import "testing"

func TestLoadConfigDefaults(t *testing.T) {
	t.Setenv("HOST_ADDR", "")
	t.Setenv("REDIS_ADDR", "")
	cfg := loadConfig()
	if cfg.hostAddr != "localhost:8081" || cfg.redisAddr != "localhost:6379" {
		t.Fatalf("unexpected defaults: %+v", cfg)
	}
}

func TestLoadConfigFromEnv(t *testing.T) {
	t.Setenv("HOST_ADDR", "10.0.0.1:9000")
	t.Setenv("REDIS_ADDR", "10.0.0.2:6380")
	cfg := loadConfig()
	if cfg.hostAddr != "10.0.0.1:9000" || cfg.redisAddr != "10.0.0.2:6380" {
		t.Fatalf("unexpected config: %+v", cfg)
	}
}
