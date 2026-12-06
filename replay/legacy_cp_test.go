package replay

import (
	"encoding/json"
	"os"
	"path/filepath"
	"testing"
)

func TestReadLegacyV1Checkpoint(t *testing.T) {
	path := filepath.Join(t.TempDir(), "checkpoint.json")
	legacy := Checkpoint{Format: FormatLegacy, WALOffset: 7, CreatedAt: 1, State: []byte(`{"gate":{}}`)}
	// Bypass WriteCheckpoint's v2-only guard to materialize an on-disk v1 file.
	raw, err := json.MarshalIndent(legacy, "", "  ")
	if err != nil {
		t.Fatal(err)
	}
	if err = os.WriteFile(path, raw, 0o600); err != nil {
		t.Fatal(err)
	}
	got, err := ReadCheckpoint(path)
	if err != nil {
		t.Fatal(err)
	}
	if got.Format != FormatLegacy || got.WALOffset != 7 || got.Boundaries != nil {
		t.Fatalf("legacy checkpoint decoded incorrectly: %+v", got)
	}
}

func TestWriteCheckpointRejectsV1AndMissingBoundaries(t *testing.T) {
	dir := t.TempDir()
	if err := WriteCheckpoint(filepath.Join(dir, "c.json"), Checkpoint{Format: FormatLegacy, WALOffset: 1, State: []byte(`{}`)}); err == nil {
		t.Fatal("v1 write accepted")
	}
	boundaries := &Boundaries{InputWALOffset: 2}
	if err := WriteCheckpoint(filepath.Join(dir, "c2.json"), Checkpoint{Format: FormatV2, WALOffset: 1, State: []byte(`{}`), Boundaries: boundaries}); err == nil {
		t.Fatal("wal_offset/boundary mismatch accepted")
	}
	if err := WriteCheckpoint(filepath.Join(dir, "c3.json"), Checkpoint{Format: FormatV2, WALOffset: 2, State: []byte(`{}`), Boundaries: boundaries}); err != nil {
		t.Fatalf("valid v2 checkpoint rejected: %v", err)
	}
}
