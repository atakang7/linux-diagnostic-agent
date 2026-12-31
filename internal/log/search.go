package log

import (
	"bufio"
	"compress/gzip"
	"context"
	"fmt"
	"io"
	"os"
	"strings"
	"sync"
	"time"
)

// Search request limits shared by every caller that accepts remote searches.
const (
	MaxSearchFiles    = 128
	MaxSearchKeywords = 16
	maxSearchWorkers  = 4
)

// ValidateSearchRequest checks the file and keyword counts of a search.
func ValidateSearchRequest(req FileProcessRequest) error {
	if len(req.Files) == 0 || len(req.Files) > MaxSearchFiles ||
		len(req.Keywords) == 0 || len(req.Keywords) > MaxSearchKeywords {
		return fmt.Errorf("search requires 1-%d files and 1-%d keywords", MaxSearchFiles, MaxSearchKeywords)
	}
	return nil
}

func (c *Collector) ProcessFiles(ctx context.Context, req FileProcessRequest) error {
	if err := ValidateSearchRequest(req); err != nil {
		return err
	}
	if err := c.checkInventory(req.Files); err != nil {
		return err
	}

	searchID := fmt.Sprintf("search:%d", time.Now().UnixNano())
	metaKey := searchID + ":meta"
	meta := map[string]interface{}{
		"status":     "processing",
		"start_time": time.Now().UTC().Format(time.RFC3339),
		"files":      strings.Join(req.Files, ","),
		"keywords":   strings.Join(req.Keywords, ","),
	}
	if err := c.redisClient.HSet(ctx, metaKey, meta).Err(); err != nil {
		return fmt.Errorf("store search metadata: %w", err)
	}
	_ = c.redisClient.Expire(ctx, metaKey, redisKeyExpiry).Err()

	// Bounded per-search workers avoid races between concurrent requests.
	workers := len(req.Files)
	if workers > maxSearchWorkers {
		workers = maxSearchWorkers
	}
	c.updateWorkerCount(workers)
	queue := make(chan string)
	errs := make(chan error, len(req.Files))
	var wg sync.WaitGroup
	for i := 0; i < workers; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for name := range queue {
				if err := c.processFile(ctx, name, req.Keywords, searchID); err != nil {
					errs <- fmt.Errorf("process %s: %w", name, err)
				}
			}
		}()
	}
	for _, name := range req.Files {
		select {
		case <-ctx.Done():
			close(queue)
			wg.Wait()
			return ctx.Err()
		case queue <- name:
		}
	}
	close(queue)
	wg.Wait()
	close(errs)

	var failures []string
	for err := range errs {
		failures = append(failures, err.Error())
		c.recordError(err.Error())
	}
	status := "completed"
	if len(failures) > 0 {
		status = "failed"
	}
	_ = c.redisClient.HSet(ctx, metaKey, map[string]interface{}{
		"status":   status,
		"end_time": time.Now().UTC().Format(time.RFC3339),
		"errors":   strings.Join(failures, "; "),
	}).Err()
	go c.startConsumer(ctx, searchID)
	if len(failures) > 0 {
		return fmt.Errorf("search errors: %s", strings.Join(failures, "; "))
	}
	return nil
}

// checkInventory ensures every requested path is a discovered log file.
// Only files discovered under configured log roots may be queried by the
// remote service. Never open arbitrary requested paths.
func (c *Collector) checkInventory(paths []string) error {
	c.mutex.RLock()
	defer c.mutex.RUnlock()
	for _, path := range paths {
		entry, ok := c.knownFiles[path]
		if !ok || entry.IsDirectory {
			return fmt.Errorf("file is not in the discovered log inventory: %s", path)
		}
	}
	return nil
}

func (c *Collector) processFile(ctx context.Context, filePath string, keywords []string, searchID string) error {
	file, err := os.Open(filePath)
	if err != nil {
		return fmt.Errorf("failed to open file: %w", err)
	}
	defer file.Close()

	var reader io.Reader = file
	if strings.HasSuffix(strings.ToLower(filePath), ".gz") {
		gz, err := gzip.NewReader(file)
		if err != nil {
			return fmt.Errorf("open compressed log: %w", err)
		}
		defer gz.Close()
		reader = gz
	}

	var batch []LogEntry
	lineNum := 0
	var bytesScanned int
	scanner := bufio.NewScanner(reader)
	scanner.Buffer(make([]byte, chunkSize), chunkSize)

	// Expensive search
	for scanner.Scan() {
		select {
		case <-ctx.Done():
			return ctx.Err()
		default:
			lineNum++
			line := scanner.Text()
			bytesScanned += len(line)

			if keyword, ok := matchKeyword(line, keywords); ok {
				batch = append(batch, newLogEntry(filePath, line, lineNum, keyword))
			}

			if len(batch) >= maxBatchSize {
				if err := c.bufferBatch(ctx, batch, searchID); err != nil {
					return fmt.Errorf("buffer log batch: %w", err)
				}
				batch = make([]LogEntry, 0, maxBatchSize)
			}
		}
	}

	// Buffer remaining entries
	if len(batch) > 0 {
		if err := c.bufferBatch(ctx, batch, searchID); err != nil {
			return fmt.Errorf("buffer final log batch: %w", err)
		}
	}

	c.updateStats(lineNum, bytesScanned)
	return scanner.Err()
}

// matchKeyword returns the first keyword contained in line.
func matchKeyword(line string, keywords []string) (string, bool) {
	for _, keyword := range keywords {
		if strings.Contains(line, keyword) {
			return keyword, true
		}
	}
	return "", false
}

// newLogEntry builds the search result for a matching line.
func newLogEntry(filePath, line string, lineNum int, keyword string) LogEntry {
	kind := getNotificationType(keyword)
	return LogEntry{
		Filename:  filePath,
		Line:      line,
		LineNum:   lineNum,
		Timestamp: time.Now(),
		Type:      kind,
		Level:     string(kind),
	}
}

func getNotificationType(keyword string) NotificationType {
	if strings.EqualFold(keyword, "error") {
		return Error
	} else if strings.EqualFold(keyword, "warning") {
		return Warning
	}
	return Other
}
