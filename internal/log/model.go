package log

import (
	"time"
)

type LogFile struct {
	Path        string    `json:"path"`
	ParentPath  string    `json:"parent_path"`
	Name        string    `json:"name"`
	IsDirectory bool      `json:"is_directory"`
	Size        int64     `json:"size"`
	ModTime     time.Time `json:"mod_time"`
	IsGzipped   bool      `json:"is_gzipped"`
}

type NotificationType string

const (
	Warning NotificationType = "warning"
	Error   NotificationType = "error"
	Other   NotificationType = "other"
)

type LogEntry struct {
	Filename  string           `json:"filename"`
	Line      string           `json:"line"`
	LineNum   int              `json:"line_num"`
	Timestamp time.Time        `json:"timestamp"`
	Type      NotificationType `json:"notification_type"`
	Level     string           `json:"level"`
}

type FileProcessRequest struct {
	Files    []string `json:"files"`
	Keywords []string `json:"keywords"`
}

type CollectorStats struct {
	ProcessedFiles   int64
	ProcessedLines   int64
	BytesProcessed   int64
	BufferedBatches  int64
	DeliveredBatches int64
	Errors           int64
	LastError        string
	LastErrorTime    time.Time
	CurrentWorkers   int
}
