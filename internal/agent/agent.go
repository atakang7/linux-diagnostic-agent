// internal/agent/agent.go
package agent

import (
	"context"
	"encoding/json"
	"fmt"
	"log"
	"sync"
	"time"

	logcollect "diagnostic-agent/internal/log"
	"diagnostic-agent/internal/network"
	"diagnostic-agent/internal/tunnel"
)

type Agent struct {
	networkCollector *network.Collector
	logCollector     *logcollect.Collector
	tunnel           *tunnel.Tunnel
	redisAddr        string
	activeSearches   sync.WaitGroup
	stats            AgentStats
	statsMutex       sync.RWMutex
}

func New(hostAddr, redisAddr string) (*Agent, error) {
	networkCollector, err := network.New(redisAddr)
	if err != nil {
		return nil, fmt.Errorf("failed to create network collector: %w", err)
	}

	logCollector, err := logcollect.New(redisAddr)
	if err != nil {
		_ = networkCollector.Close()
		return nil, fmt.Errorf("failed to create log collector: %w", err)
	}

	return &Agent{
		networkCollector: networkCollector,
		logCollector:     logCollector,
		tunnel:           tunnel.New(hostAddr),
		redisAddr:        redisAddr,
	}, nil
}

func (a *Agent) Run(ctx context.Context) error {
	log.Println(`
	_____
   /     \
  /       \
 /_________\
|          |
|  Diagnostic |
|   Agent   |
|__________|
	`)

	// Connect tunnel
	if err := a.tunnel.Connect(ctx); err != nil {
		return fmt.Errorf("failed to connect tunnel: %w", err)
	}
	defer a.tunnel.Close()
	defer a.logCollector.Close()
	defer a.networkCollector.Close()

	// The initial inventory must exist before the first log_list and before
	// processing remote searches; otherwise the first update may take minutes.
	if err := a.logCollector.Refresh(ctx); err != nil {
		return fmt.Errorf("discover initial logs: %w", err)
	}

	log.Println("Starting collectors...")
	var collectors sync.WaitGroup
	collectors.Add(2)
	go func() {
		defer collectors.Done()
		a.logCollector.Start(ctx)
	}()
	go func() {
		defer collectors.Done()
		a.networkCollector.Start(ctx)
	}()
	var wg sync.WaitGroup
	wg.Add(3)

	go func() {
		defer wg.Done()
		a.handleCommands(ctx)
	}()

	go func() {
		defer wg.Done()
		a.handleNetworkMetrics(ctx)
	}()

	go func() {
		defer wg.Done()
		a.handleLogs(ctx)
	}()

	wg.Wait()
	collectors.Wait()
	return nil
}

func (a *Agent) handleCommands(ctx context.Context) {
	for {
		select {
		case <-ctx.Done():
			return
		case raw := <-a.tunnel.Commands():
			var msg struct {
				Type    MessageType     `json:"type"`
				Payload json.RawMessage `json:"payload"`
			}
			if err := json.Unmarshal(raw, &msg); err != nil {
				log.Printf("[AGENT] invalid command: %v", err)
				continue
			}
			switch msg.Type {
			case TypeLogSearch:
				var cmd LogSearchCommand
				if err := json.Unmarshal(msg.Payload, &cmd); err != nil {
					a.recordError(err)
					continue
				}
				if err := logcollect.ValidateSearchRequest(cmd.request()); err != nil {
					log.Printf("[AGENT] rejecting log search with invalid file/keyword count")
					continue
				}
				a.handleSearchCommand(ctx, cmd)
			default:
				log.Printf("[AGENT] ignoring unsupported command: %s", msg.Type)
			}
		}
	}
}

func (a *Agent) handleSearchCommand(ctx context.Context, cmd LogSearchCommand) {
	a.updateStats(func(s *AgentStats) {
		s.ActiveSearches++
	})

	a.activeSearches.Add(1)
	go func() {
		defer a.activeSearches.Done()
		defer a.updateStats(func(s *AgentStats) {
			s.ActiveSearches--
		})
		log.Printf("[AGENT] searching %d files", len(cmd.Files))
		if err := a.logCollector.ProcessFiles(ctx, cmd.request()); err != nil {
			log.Printf("[AGENT][ERROR] File processing failed: %v", err)
			a.recordError(err)
			a.updateStats(func(s *AgentStats) {
				s.FailedSearches++
			})
		} else {
			a.updateStats(func(s *AgentStats) {
				s.CompletedSearches++
			})
		}
	}()
}

func (a *Agent) handleNetworkMetrics(ctx context.Context) {
	for {
		select {
		case <-ctx.Done():
			return
		case metrics := <-a.networkCollector.Metrics():
			msg := Message{
				Type:    TypeMetrics,
				Payload: metrics,
			}
			if a.sendMessage(msg, "network metrics") == nil {
				a.recordSent(metrics)
			}
		}
	}
}

func (a *Agent) handleLogs(ctx context.Context) {
	log.Println("[AGENT] Starting log handler")
	logChan := a.logCollector.GetLogChannel()
	discoverTicker := time.NewTicker(5 * time.Minute)
	defer discoverTicker.Stop()

	// Send initial file list
	if files := a.logCollector.GetDiscoveredFiles(); len(files) > 0 {
		log.Printf("[AGENT] Sending initial file list: found %d files", len(files))
		msg := Message{
			Type:    TypeLogList,
			Payload: files,
		}
		if a.sendMessage(msg, "initial file list") == nil {
			a.updateStats(func(s *AgentStats) {
				s.MessagesSent++
			})
		}
	}

	for {
		select {
		case <-ctx.Done():
			log.Printf("[AGENT] Log handler shutting down...")
			// Wait for active searches to complete
			a.activeSearches.Wait()
			return

		case logEntries := <-logChan:
			if len(logEntries) == 0 {
				continue
			}

			a.sendLogEntries(logEntries)

		case <-discoverTicker.C:
			files := a.logCollector.GetDiscoveredFiles()
			msg := Message{
				Type:    TypeLogList,
				Payload: files,
			}
			if a.sendMessage(msg, "file list update") == nil {
				a.recordSent(files)
			}
			a.logStats()
		}
	}
}

// sendLogEntries delivers a batch of search results, retrying with
// exponential backoff.
func (a *Agent) sendLogEntries(logEntries []logcollect.LogEntry) {
	msg := Message{
		Type:    TypeLogData,
		Payload: logEntries,
	}

	const maxRetries = 3
	for attempt := 0; attempt < maxRetries; attempt++ {
		if err := a.tunnel.Send(msg); err != nil {
			if attempt == maxRetries-1 {
				log.Printf("[AGENT][ERROR] Failed to send log entries after %d attempts: %v", maxRetries, err)
				a.recordError(err)
				break
			}
			backoff := time.Duration(1<<attempt) * time.Second
			time.Sleep(backoff)
			continue
		}

		a.recordSent(logEntries)
		break
	}
}

// sendMessage sends msg over the tunnel, logging and recording a failure.
func (a *Agent) sendMessage(msg Message, what string) error {
	if err := a.tunnel.Send(msg); err != nil {
		log.Printf("[AGENT][ERROR] Failed to send %s: %v", what, err)
		a.recordError(err)
		return err
	}
	return nil
}

// logStats prints agent and log collector counters.
func (a *Agent) logStats() {
	stats := a.GetStats()
	collectorStats := a.logCollector.GetStats()
	log.Printf(`[AGENT] Stats:
				Active Searches: %d
				Completed Searches: %d
				Failed Searches: %d
				Messages Sent: %d
				Bytes Sent: %d
				Processed Lines: %d
				Buffered Batches: %d
				Delivered Batches: %d`,
		stats.ActiveSearches,
		stats.CompletedSearches,
		stats.FailedSearches,
		stats.MessagesSent,
		stats.BytesSent,
		collectorStats.ProcessedLines,
		collectorStats.BufferedBatches,
		collectorStats.DeliveredBatches,
	)
}
