package log

import (
	"context"
	"fmt"
	"log"
	"sync"
	"time"

	"github.com/go-redis/redis/v8"
)

const (
	chunkSize            = 10 * 1024 * 1024 // 10MB chunks for processing
	maxBatchSize         = 1000
	deliveryRateLimit    = 1 * time.Second // Time between sending batches to client
	redisKeyExpiry       = 24 * time.Hour  // How long to keep results in Redis
	defaultChannelBuffer = 200             // Default size for the log channel buffer
)

type Collector struct {
	redisClient  *redis.Client
	logChan      chan []LogEntry
	knownFiles   map[string]LogFile
	mutex        sync.RWMutex
	lastUpdate   time.Time
	updatePeriod time.Duration
	stats        CollectorStats
	statsMutex   sync.RWMutex
}

func New(redisAddr string) (*Collector, error) {
	rdb := redis.NewClient(&redis.Options{
		Addr: redisAddr,
		DB:   0,
	})

	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()

	if err := rdb.Ping(ctx).Err(); err != nil {
		_ = rdb.Close()
		return nil, fmt.Errorf("redis connection failed: %w", err)
	}

	return &Collector{
		redisClient:  rdb,
		logChan:      make(chan []LogEntry, defaultChannelBuffer),
		knownFiles:   make(map[string]LogFile),
		updatePeriod: 1 * time.Minute,
	}, nil
}

func (c *Collector) Close() error {
	return c.redisClient.Close()
}

func (c *Collector) Refresh(ctx context.Context) error {
	return c.updateLogFiles(ctx)
}

func (c *Collector) Start(ctx context.Context) {
	ticker := time.NewTicker(c.updatePeriod)
	defer ticker.Stop()

	for {
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
			if err := c.updateLogFiles(ctx); err != nil {
				log.Printf("Log file discovery failed: %v", err)
			}
		}
	}
}

func (c *Collector) GetLogChannel() <-chan []LogEntry {
	return c.logChan
}
