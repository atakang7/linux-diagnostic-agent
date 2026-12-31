// cmd/main.go
package main

import (
	"context"
	"log"
	"os"
	"os/signal"
	"syscall"

	"diagnostic-agent/internal/agent"
)

// config holds the agent's environment-driven settings.
type config struct {
	hostAddr  string // HOST_ADDR: diagnostic client TCP listener
	redisAddr string // REDIS_ADDR: Redis connection
}

func loadConfig() config {
	return config{
		hostAddr:  envOr("HOST_ADDR", "localhost:8081"),
		redisAddr: envOr("REDIS_ADDR", "localhost:6379"),
	}
}

// envOr returns the environment value for key, or fallback when it is empty.
func envOr(key, fallback string) string {
	if value := os.Getenv(key); value != "" {
		return value
	}
	return fallback
}

func main() {
	cfg := loadConfig()

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	a, err := agent.New(cfg.hostAddr, cfg.redisAddr)
	if err != nil {
		log.Fatalf("Failed to initialize agent: %v", err)
	}

	sigChan := make(chan os.Signal, 1)
	signal.Notify(sigChan, syscall.SIGINT, syscall.SIGTERM)

	go func() {
		<-sigChan
		log.Println("Shutting down...")
		cancel()
	}()

	// Run agent
	if err := a.Run(ctx); err != nil {
		log.Fatalf("Agent error: %v", err)
	}
}
