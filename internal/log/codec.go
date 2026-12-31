package log

import (
	"bytes"
	"compress/gzip"
	"encoding/json"
	"fmt"
)

// resultsKey names the Redis list that buffers a search's compressed batches.
func resultsKey(searchID string) string {
	return fmt.Sprintf("%s:results", searchID)
}

// encodeBatch serializes log entries as gzip-compressed JSON.
func encodeBatch(entries []LogEntry) ([]byte, error) {
	var buf bytes.Buffer
	gz := gzip.NewWriter(&buf)
	if err := json.NewEncoder(gz).Encode(entries); err != nil {
		_ = gz.Close()
		return nil, fmt.Errorf("failed to encode entries: %w", err)
	}
	if err := gz.Close(); err != nil {
		return nil, fmt.Errorf("finish compressed batch: %w", err)
	}
	return buf.Bytes(), nil
}

// decodeBatch reverses encodeBatch.
func decodeBatch(data []byte) ([]LogEntry, error) {
	gz, err := gzip.NewReader(bytes.NewReader(data))
	if err != nil {
		return nil, fmt.Errorf("failed to create gzip reader: %w", err)
	}
	defer gz.Close()

	var entries []LogEntry
	if err := json.NewDecoder(gz).Decode(&entries); err != nil {
		return nil, fmt.Errorf("failed to decode entries: %w", err)
	}
	return entries, nil
}
