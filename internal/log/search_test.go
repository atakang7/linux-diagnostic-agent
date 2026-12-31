package log

import (
	"os"
	"path/filepath"
	"reflect"
	"sort"
	"strings"
	"testing"
)

func TestValidateSearchRequest(t *testing.T) {
	many := func(n int) []string { return make([]string, n) }
	cases := []struct {
		name    string
		req     FileProcessRequest
		wantErr bool
	}{
		{"ok", FileProcessRequest{Files: many(1), Keywords: many(1)}, false},
		{"max", FileProcessRequest{Files: many(MaxSearchFiles), Keywords: many(MaxSearchKeywords)}, false},
		{"no files", FileProcessRequest{Keywords: many(1)}, true},
		{"no keywords", FileProcessRequest{Files: many(1)}, true},
		{"too many files", FileProcessRequest{Files: many(MaxSearchFiles + 1), Keywords: many(1)}, true},
		{"too many keywords", FileProcessRequest{Files: many(1), Keywords: many(MaxSearchKeywords + 1)}, true},
	}
	for _, tc := range cases {
		err := ValidateSearchRequest(tc.req)
		if (err != nil) != tc.wantErr {
			t.Fatalf("%s: err = %v, wantErr %v", tc.name, err, tc.wantErr)
		}
	}
	if err := ValidateSearchRequest(FileProcessRequest{}); err == nil ||
		err.Error() != "search requires 1-128 files and 1-16 keywords" {
		t.Fatalf("unexpected error text: %v", err)
	}
}

func TestMatchKeywordAndEntry(t *testing.T) {
	kw, ok := matchKeyword("disk WARNING then ERROR", []string{"ERROR", "WARNING"})
	if !ok || kw != "ERROR" {
		t.Fatalf("first listed keyword should win, got %q %v", kw, ok)
	}
	if _, ok := matchKeyword("all good", []string{"error"}); ok {
		t.Fatal("unexpected match")
	}
	entry := newLogEntry("/var/log/a.log", "x error", 7, "Error")
	if entry.Type != Error || entry.Level != "error" || entry.LineNum != 7 || entry.Filename != "/var/log/a.log" {
		t.Fatalf("unexpected entry: %+v", entry)
	}
	if getNotificationType("WARNING") != Warning || getNotificationType("panic") != Other {
		t.Fatal("unexpected notification type")
	}
}

func TestBatchCodecRoundTrip(t *testing.T) {
	in := []LogEntry{{Filename: "a", Line: "l", LineNum: 1, Type: Other, Level: "other"}}
	data, err := encodeBatch(in)
	if err != nil {
		t.Fatal(err)
	}
	out, err := decodeBatch(data)
	if err != nil {
		t.Fatal(err)
	}
	if len(out) != 1 || out[0].Filename != "a" || out[0].LineNum != 1 {
		t.Fatalf("unexpected round trip: %+v", out)
	}
	if resultsKey("search:1") != "search:1:results" {
		t.Fatal("unexpected results key")
	}
}

func TestDiscoverLogFiles(t *testing.T) {
	root := t.TempDir()
	for _, name := range []string{"app.log", "old.log.gz", "notes.txt", "image.png"} {
		if err := os.WriteFile(filepath.Join(root, name), []byte("x"), 0o600); err != nil {
			t.Fatal(err)
		}
	}
	if err := os.Symlink(filepath.Join(root, "app.log"), filepath.Join(root, "link.log")); err != nil {
		t.Fatal(err)
	}
	files, err := discoverLogFiles([]string{root, " "})
	if err != nil {
		t.Fatal(err)
	}
	var got []string
	for _, f := range files {
		if strings.HasPrefix(f.Path, root) && !f.IsDirectory {
			got = append(got, filepath.Base(f.Path))
		}
	}
	sort.Strings(got)
	want := []string{"app.log", "notes.txt", "old.log.gz"}
	if !reflect.DeepEqual(got, want) {
		t.Fatalf("got %v, want %v", got, want)
	}
}

func TestConfiguredLogRoots(t *testing.T) {
	t.Setenv("LOG_ROOTS", "")
	if got := configuredLogRoots(); !reflect.DeepEqual(got, []string{"/var/log"}) {
		t.Fatalf("default roots = %v", got)
	}
	t.Setenv("LOG_ROOTS", "/a"+string(os.PathListSeparator)+"/b")
	if got := configuredLogRoots(); !reflect.DeepEqual(got, []string{"/a", "/b"}) {
		t.Fatalf("configured roots = %v", got)
	}
}
