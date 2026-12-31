package agent

import logcollect "diagnostic-agent/internal/log"

// Wire protocol shared with the diagnostic client: newline-delimited JSON
// envelopes carrying a type and a payload.

type MessageType string

const (
	TypeMetrics   MessageType = "metrics"
	TypeLogList   MessageType = "log_list"
	TypeLogData   MessageType = "log_data"
	TypeLogSearch MessageType = "log_search"
	TypeCommand   MessageType = "command"
)

type Message struct {
	Type    MessageType `json:"type"`
	Payload interface{} `json:"payload"`
}

type LogSearchCommand struct {
	Files    []string `json:"files"`
	Keywords []string `json:"keywords"`
}

func (c LogSearchCommand) request() logcollect.FileProcessRequest {
	return logcollect.FileProcessRequest{
		Files:    c.Files,
		Keywords: c.Keywords,
	}
}
