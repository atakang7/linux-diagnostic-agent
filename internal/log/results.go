package log

import (
	"context"
	"fmt"
	"log"
	"time"

	"github.com/go-redis/redis/v8"
)

func (c *Collector) bufferBatch(ctx context.Context, entries []LogEntry, searchID string) error {
	data, err := encodeBatch(entries)
	if err != nil {
		return err
	}

	key := resultsKey(searchID)
	if err := c.redisClient.RPush(ctx, key, data).Err(); err != nil {
		return fmt.Errorf("failed to store in Redis: %w", err)
	}

	c.redisClient.Expire(ctx, key, redisKeyExpiry)
	c.updateBufferStats(len(entries))
	return nil
}

func (c *Collector) startConsumer(ctx context.Context, searchID string) {
	throttle := time.NewTicker(deliveryRateLimit)
	defer throttle.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-throttle.C:
			entries, err := c.consumeBatch(ctx, searchID)
			if err == redis.Nil {
				return // all buffered search results delivered; no lingering goroutine
			}
			if err != nil {
				log.Printf("[LOG] failed to deliver search batch: %v", err)
				return
			}
			select {
			case c.logChan <- entries:
				c.updateDeliveryStats(len(entries))
			case <-ctx.Done():
				return
			}
		}
	}
}

func (c *Collector) consumeBatch(ctx context.Context, searchID string) ([]LogEntry, error) {
	result, err := c.redisClient.LPop(ctx, resultsKey(searchID)).Result()
	if err != nil {
		return nil, err
	}
	return decodeBatch([]byte(result))
}
