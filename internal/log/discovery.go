package log

import (
	"bytes"
	"compress/gzip"
	"context"
	"encoding/json"
	"fmt"
	"log"
	"os"
	"path/filepath"
	"strings"
	"time"
)

// inventoryKey is the Redis key holding the compressed discovered-file list.
const inventoryKey = "log_files"

func (c *Collector) updateLogFiles(ctx context.Context) error {
	files, err := discoverLogFiles(configuredLogRoots())
	if err != nil {
		return err
	}

	c.mutex.Lock()
	inventory := make(map[string]LogFile, len(files))
	for _, file := range files {
		inventory[file.Path] = file
	}
	c.knownFiles = inventory
	c.lastUpdate = time.Now()
	c.mutex.Unlock()

	var buf bytes.Buffer
	gz := gzip.NewWriter(&buf)
	if err := json.NewEncoder(gz).Encode(files); err != nil {
		return fmt.Errorf("failed to encode files: %w", err)
	}
	gz.Close()

	return c.redisClient.Set(ctx, inventoryKey, buf.Bytes(), redisKeyExpiry).Err()
}

func (c *Collector) GetDiscoveredFiles() []LogFile {
	c.mutex.RLock()
	defer c.mutex.RUnlock()

	files := make([]LogFile, 0, len(c.knownFiles))
	for _, file := range c.knownFiles {
		if info, err := os.Stat(file.Path); err == nil {
			file.Size = info.Size()
			file.ModTime = info.ModTime()
			files = append(files, file)
		}
	}
	return files
}

// configuredLogRoots returns LOG_ROOTS split on the OS path-list separator,
// or /var/log when it is unset.
func configuredLogRoots() []string {
	if configured := os.Getenv("LOG_ROOTS"); configured != "" {
		return strings.Split(configured, string(os.PathListSeparator))
	}
	return []string{"/var/log"}
}

// discoverLogFiles walks the roots and returns log files plus the parent
// directories needed to navigate to them. Symlinks are never followed.
func discoverLogFiles(roots []string) ([]LogFile, error) {
	var files []LogFile
	seen := make(map[string]struct{})
	add := func(file LogFile) {
		if _, ok := seen[file.Path]; !ok {
			seen[file.Path] = struct{}{}
			files = append(files, file)
		}
	}
	for _, root := range roots {
		if strings.TrimSpace(root) == "" {
			continue
		}
		root, err := filepath.Abs(root)
		if err != nil {
			return nil, err
		}
		// Represent parent directories so the client's root file tree is
		// navigable even when the configured root is several levels deep.
		for parent := filepath.Dir(root); parent != "/" && parent != "."; parent = filepath.Dir(parent) {
			info, err := os.Stat(parent)
			if err != nil || !info.IsDir() {
				continue
			}
			add(LogFile{
				Path: parent, ParentPath: filepath.Dir(parent),
				Name: filepath.Base(parent), IsDirectory: true,
				Size: info.Size(), ModTime: info.ModTime(),
			})
		}
		err = filepath.WalkDir(root, func(path string, entry os.DirEntry, walkErr error) error {
			if walkErr != nil {
				if path == root {
					return walkErr
				}
				log.Printf("[LOG] skipping inaccessible path %s: %v", path, walkErr)
				return nil
			}
			if entry.Type()&os.ModeSymlink != 0 {
				return nil
			}
			if !entry.IsDir() && (!entry.Type().IsRegular() || !isLogFile(path)) {
				return nil
			}
			info, err := entry.Info()
			if err != nil {
				return nil
			}
			parent := filepath.Dir(path)
			add(LogFile{
				Path:        path,
				ParentPath:  parent,
				Name:        entry.Name(),
				IsDirectory: entry.IsDir(),
				Size:        info.Size(),
				ModTime:     info.ModTime(),
				IsGzipped:   strings.HasSuffix(strings.ToLower(path), ".gz"),
			})
			return nil
		})
		if err != nil {
			return nil, fmt.Errorf("discover logs under %s: %w", root, err)
		}
	}
	return files, nil
}

// isLogFile reports whether a path has a supported log extension.
func isLogFile(path string) bool {
	ext := strings.ToLower(filepath.Ext(path))
	return ext == ".log" || ext == ".txt" || strings.HasSuffix(strings.ToLower(path), ".log.gz")
}
