package agent

import (
	"encoding/json"
	"time"
)

type AgentStats struct {
	ActiveSearches    int64
	CompletedSearches int64
	FailedSearches    int64
	MessagesSent      int64
	BytesSent         int64
	LastError         string
	LastErrorTime     time.Time
}

// recordSent counts a delivered message and its JSON payload size.
func (a *Agent) recordSent(payload interface{}) {
	if data, err := json.Marshal(payload); err == nil {
		a.updateStats(func(s *AgentStats) {
			s.MessagesSent++
			s.BytesSent += int64(len(data))
		})
	}
}

func (a *Agent) updateStats(updater func(*AgentStats)) {
	a.statsMutex.Lock()
	defer a.statsMutex.Unlock()
	updater(&a.stats)
}

func (a *Agent) recordError(err error) {
	a.statsMutex.Lock()
	defer a.statsMutex.Unlock()
	a.stats.LastError = err.Error()
	a.stats.LastErrorTime = time.Now()
}

func (a *Agent) GetStats() AgentStats {
	a.statsMutex.RLock()
	defer a.statsMutex.RUnlock()
	return a.stats
}
