package replay

import (
	"os"
	"path/filepath"
	"testing"
)

func TestWALDetectsTornTail(t *testing.T) {
	path := filepath.Join(t.TempDir(), "input.wal")
	wal, err := OpenWAL(path)
	if err != nil {
		t.Fatal(err)
	}
	if _, err = wal.Append("x", 1, map[string]int{"n": 1}); err != nil {
		t.Fatal(err)
	}
	file, err := os.OpenFile(path, os.O_APPEND|os.O_WRONLY, 0)
	if err != nil {
		t.Fatal(err)
	}
	_, _ = file.Write([]byte{0, 0, 0, 0, 0, 0, 0, 9, 1, 2})
	_ = file.Close()
	if _, err = OpenWAL(path); err == nil {
		t.Fatal("torn tail accepted")
	}
}

func TestV1RoundTrip(t *testing.T) {
	input := V1Snapshot{Records: []V1Record{{Side: "left", Source: "s", Partition: "p", Sequence: 1, Key: "k", Timestamp: 10}}, Frontiers: map[string]int64{"right/r/p": 20}, Cursors: map[string]uint64{"sink": 2}}
	raw, err := EncodeV1(input)
	if err != nil {
		t.Fatal(err)
	}
	decoded, err := DecodeV1(raw)
	if err != nil || decoded.Format != "peggedstream-v1" || len(decoded.Records) != 1 {
		t.Fatalf("decoded=%+v err=%v", decoded, err)
	}
}
