package log

import (
	"time"
)

func (c *Collector) updateStats(lineCount, batchSize int) {
	c.statsMutex.Lock()
	defer c.statsMutex.Unlock()
	c.stats.ProcessedLines += int64(lineCount)
	c.stats.BytesProcessed += int64(batchSize)
	c.stats.ProcessedFiles++
}

func (c *Collector) updateBufferStats(count int) {
	c.statsMutex.Lock()
	defer c.statsMutex.Unlock()
	c.stats.BufferedBatches++
}

func (c *Collector) updateDeliveryStats(count int) {
	c.statsMutex.Lock()
	defer c.statsMutex.Unlock()
	c.stats.DeliveredBatches++
}

func (c *Collector) recordError(errMsg string) {
	c.statsMutex.Lock()
	defer c.statsMutex.Unlock()
	c.stats.Errors++
	c.stats.LastError = errMsg
	c.stats.LastErrorTime = time.Now()
}

func (c *Collector) updateWorkerCount(count int) {
	c.statsMutex.Lock()
	defer c.statsMutex.Unlock()
	c.stats.CurrentWorkers = count
}

func (c *Collector) GetStats() CollectorStats {
	c.statsMutex.RLock()
	defer c.statsMutex.RUnlock()
	return c.stats
}
