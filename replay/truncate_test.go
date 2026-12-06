package replay

import (
	"encoding/json"
	"os"
	"path/filepath"
	"testing"
)

func TestWALHeaderAndPrefixTruncation(t *testing.T) {
	path := filepath.Join(t.TempDir(), "input.wal")
	wal, err := OpenWAL(path)
	if err != nil {
		t.Fatal(err)
	}
	for i := 0; i < 5; i++ {
		if _, err = wal.Append("command", int64(i+1), map[string]int{"n": i}); err != nil {
			t.Fatal(err)
		}
	}
	if base := wal.BaseOffset(); base != 1 {
		t.Fatalf("fresh wal base = %d, want 1", base)
	}
	result, err := wal.TruncatePrefix(4)
	if err != nil {
		t.Fatal(err)
	}
	if result.RemovedFrames != 3 || result.KeptFrames != 2 || result.KeptFromOffset != 4 {
		t.Fatalf("unexpected truncate result %+v", result)
	}
	// Absolute offsets must continue across the truncation boundary.
	if base := wal.BaseOffset(); base != 4 {
		t.Fatalf("truncated base = %d, want 4", base)
	}
	if next := wal.NextOffset(); next != 6 {
		t.Fatalf("next offset = %d, want 6", next)
	}
	frame, err := wal.Append("frontier", 6, map[string]int{"n": 6})
	if err != nil || frame.Offset != 6 {
		t.Fatalf("post-truncate append frame=%+v err=%v", frame, err)
	}
	// Reopen from disk: header must re-establish the base and contiguity holds.
	reopened, err := OpenWAL(path)
	if err != nil {
		t.Fatal(err)
	}
	if base := reopened.BaseOffset(); base != 4 {
		t.Fatalf("reopened base = %d, want 4", base)
	}
	frames, err := reopened.ReadAll()
	if err != nil {
		t.Fatal(err)
	}
	if len(frames) != 3 || frames[0].Offset != 4 || frames[2].Offset != 6 {
		t.Fatalf("reopened frames = %+v", frames)
	}
}

func TestWALTruncateAllKeepsHeaderAndAppends(t *testing.T) {
	path := filepath.Join(t.TempDir(), "input.wal")
	wal, err := OpenWAL(path)
	if err != nil {
		t.Fatal(err)
	}
	for i := 0; i < 3; i++ {
		if _, err = wal.Append("command", int64(i), map[string]int{"n": i}); err != nil {
			t.Fatal(err)
		}
	}
	result, err := wal.TruncatePrefix(wal.NextOffset())
	if err != nil {
		t.Fatal(err)
	}
	if result.RemovedFrames != 3 || result.KeptFrames != 0 {
		t.Fatalf("unexpected result %+v", result)
	}
	frame, err := wal.Append("command", 9, map[string]int{"n": 9})
	if err != nil || frame.Offset != 4 {
		t.Fatalf("append after full truncation frame=%+v err=%v", frame, err)
	}
	reopened, err := OpenWAL(path)
	if err != nil {
		t.Fatal(err)
	}
	frames, err := reopened.ReadAll()
	if err != nil {
		t.Fatal(err)
	}
	if len(frames) != 1 || frames[0].Offset != 4 {
		t.Fatalf("frames after reopen = %+v", frames)
	}
}

func TestWALTruncateRejectsOutOfRange(t *testing.T) {
	path := filepath.Join(t.TempDir(), "input.wal")
	wal, err := OpenWAL(path)
	if err != nil {
		t.Fatal(err)
	}
	if _, err = wal.Append("command", 1, map[string]int{"n": 1}); err != nil {
		t.Fatal(err)
	}
	if _, err = wal.TruncatePrefix(wal.NextOffset() + 1); err == nil {
		t.Fatal("truncation past next offset accepted")
	}
	if _, err = wal.TruncatePrefix(0); err == nil {
		t.Fatal("zero truncation offset accepted")
	}
}

func TestWALLegacyHeaderlessFileStillReads(t *testing.T) {
	path := filepath.Join(t.TempDir(), "legacy.wal")
	// Materialize a headerless legacy frame using the raw frame writer.
	frame := Frame{Offset: 1, Kind: "command", At: 1, Data: []byte(`{"n":1}`)}
	raw, err := json.Marshal(frame)
	if err != nil {
		t.Fatal(err)
	}
	if err = appendFrame(path, raw); err != nil {
		t.Fatal(err)
	}
	wal, err := OpenWAL(path)
	if err != nil {
		t.Fatal(err)
	}
	if base := wal.BaseOffset(); base != 1 {
		t.Fatalf("legacy base = %d, want 1", base)
	}
	appended, err := wal.Append("frontier", 2, map[string]int{"n": 2})
	if err != nil || appended.Offset != 2 {
		t.Fatalf("legacy append frame=%+v err=%v", appended, err)
	}
	frames, err := wal.ReadAll()
	if err != nil || len(frames) != 2 || frames[0].Offset != 1 || frames[1].Offset != 2 {
		t.Fatalf("legacy frames=%+v err=%v", frames, err)
	}
}

func TestWALTruncateLeavesNoTempFiles(t *testing.T) {
	dir := t.TempDir()
	path := filepath.Join(dir, "input.wal")
	wal, err := OpenWAL(path)
	if err != nil {
		t.Fatal(err)
	}
	if _, err = wal.Append("command", 1, map[string]int{"n": 1}); err != nil {
		t.Fatal(err)
	}
	if _, err = wal.TruncatePrefix(2); err != nil {
		t.Fatal(err)
	}
	entries, err := os.ReadDir(dir)
	if err != nil {
		t.Fatal(err)
	}
	for _, entry := range entries {
		if filepath.Ext(entry.Name()) == ".tmp" {
			t.Fatalf("temporary file left behind: %s", entry.Name())
		}
	}
}
