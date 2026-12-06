package replay

import (
	"bytes"
	"encoding/binary"
	"errors"
	"os"
	"path/filepath"
	"strings"
	"testing"
)

func ps02FixtureRaw(t *testing.T) []byte {
	t.Helper()
	raw, err := os.ReadFile(filepath.Join("..", "testdata", "v1", "representative.json"))
	if err != nil {
		t.Fatalf("read fixture: %v", err)
	}
	return raw
}

func TestPS02ValidateCommittedFixture(t *testing.T) {
	raw := ps02FixtureRaw(t)
	snapshot, err := DecodeV1Strict(raw)
	if err != nil {
		t.Fatalf("committed fixture must be valid: %v", err)
	}
	plan, err := PlanV1Migration(snapshot)
	if err != nil {
		t.Fatalf("plan: %v", err)
	}
	if len(plan.Records) != 2 || len(plan.Frontiers) != 2 || len(plan.Cursors) != 1 {
		t.Fatalf("plan counts: %+v", plan)
	}
	if plan.Cursors[0].Name != "settlement" || plan.Cursors[0].Position != 1 {
		t.Fatalf("cursor not preserved: %+v", plan.Cursors)
	}
	// Stable content digest.
	digest2, err := V1CanonicalDigest(snapshot)
	if err != nil || digest2 != plan.Digest {
		t.Fatalf("digest unstable: %q %q err=%v", plan.Digest, digest2, err)
	}
	// Request identities are stable and migration-bound.
	ids := map[string]bool{}
	for _, planned := range plan.Records {
		if planned.Command.RequestID == "" || !strings.Contains(planned.Command.RequestID, plan.Digest[:16]) {
			t.Fatalf("unstable request id %q", planned.Command.RequestID)
		}
		if ids[planned.Command.RequestID] {
			t.Fatalf("duplicate request id %q", planned.Command.RequestID)
		}
		ids[planned.Command.RequestID] = true
		if planned.Command.Version != 1 {
			t.Fatalf("v1 record must become active version 1, got %d", planned.Command.Version)
		}
	}
}

func TestPS02ValidateV1RejectsSemanticDefects(t *testing.T) {
	valid := func() V1Snapshot {
		return V1Snapshot{
			Format: V1Format,
			Records: []V1Record{
				{Side: "left", Source: "orders", Partition: "p0", Sequence: 1, Key: "k", Timestamp: 100, Payload: map[string]string{"a": "b"}},
				{Side: "right", Source: "payments", Partition: "p0", Sequence: 1, Key: "k", Timestamp: 108},
			},
			Frontiers: map[string]int64{"left/orders/p0": 130, "right/payments/p0": 138},
			Cursors:   map[string]uint64{"settlement": 1},
		}
	}
	cases := []struct {
		name   string
		mutate func(*V1Snapshot)
		field  string
	}{
		{"wrong format", func(s *V1Snapshot) { s.Format = "peggedstream-v2" }, "format"},
		{"unknown side", func(s *V1Snapshot) { s.Records[0].Side = "middle" }, "side"},
		{"empty source", func(s *V1Snapshot) { s.Records[0].Source = "  " }, "source"},
		{"empty partition", func(s *V1Snapshot) { s.Records[0].Partition = "" }, "partition"},
		{"zero sequence", func(s *V1Snapshot) { s.Records[0].Sequence = 0 }, "sequence"},
		{"empty key", func(s *V1Snapshot) { s.Records[0].Key = "" }, "key"},
		{"deleted with payload", func(s *V1Snapshot) {
			s.Records[0].Deleted = true
			s.Records[0].Payload = map[string]string{"x": "y"}
		}, "payload"},
		{"duplicate identity", func(s *V1Snapshot) { s.Records[1] = s.Records[0] }, "duplicate"},
		{"sequence gap", func(s *V1Snapshot) { s.Records[0].Sequence = 2 }, "gap"},
		{"frontier too many components", func(s *V1Snapshot) {
			delete(s.Frontiers, "left/orders/p0")
			s.Frontiers["left/orders/p0/extra"] = 1
		}, "frontiers"},
		{"frontier bad side", func(s *V1Snapshot) {
			delete(s.Frontiers, "left/orders/p0")
			s.Frontiers["middle/orders/p0"] = 1
		}, "frontiers"},
		{"frontier empty component", func(s *V1Snapshot) {
			delete(s.Frontiers, "left/orders/p0")
			s.Frontiers["left//p0"] = 1
		}, "frontiers"},
		{"empty cursor name", func(s *V1Snapshot) { s.Cursors["  "] = 2 }, "cursors"},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			snapshot := valid()
			tc.mutate(&snapshot)
			err := ValidateV1(snapshot)
			if err == nil {
				t.Fatalf("expected rejection for %s", tc.name)
			}
			if !errors.Is(err, ErrV1Snapshot) {
				t.Fatalf("error %v does not wrap ErrV1Snapshot", err)
			}
			if !strings.Contains(err.Error(), tc.field) {
				t.Fatalf("error %q does not mention field %q", err.Error(), tc.field)
			}
		})
	}
}

func TestPS02DecodeV1StrictRejectsCorruptDocuments(t *testing.T) {
	if _, err := DecodeV1Strict([]byte("{not json")); !errors.Is(err, ErrV1Snapshot) {
		t.Fatalf("malformed json: %v", err)
	}
	unknown := []byte(`{"format":"peggedstream-v1","records":[],"frontiers":{},"cursors":{},"extra":true}`)
	if _, err := DecodeV1Strict(unknown); !errors.Is(err, ErrV1Snapshot) {
		t.Fatalf("unknown field accepted: %v", err)
	}
	trailing := append(ps02FixtureRaw(t), []byte("\n{}\n")...)
	if _, err := DecodeV1Strict(trailing); !errors.Is(err, ErrV1Snapshot) {
		t.Fatalf("trailing document accepted: %v", err)
	}
	// The lenient entry point now applies semantic validation too.
	if _, err := DecodeV1([]byte(`{"format":"peggedstream-v1","records":[{"side":"left","source":"s","partition":"p","sequence":1}]}`)); err == nil {
		t.Fatal("DecodeV1 accepted record without key")
	}
}

func TestPS02PlanOrderingIsInputIndependent(t *testing.T) {
	base := V1Snapshot{
		Format: V1Format,
		Records: []V1Record{
			{Side: "right", Source: "payments", Partition: "p0", Sequence: 1, Key: "k", Timestamp: 108},
			{Side: "left", Source: "orders", Partition: "p0", Sequence: 1, Key: "k", Timestamp: 100},
			{Side: "left", Source: "orders", Partition: "p0", Sequence: 2, Key: "k", Timestamp: 120},
		},
		Frontiers: map[string]int64{"right/payments/p0": 200, "left/orders/p0": 200},
		Cursors:   map[string]uint64{"b": 2, "a": 1},
	}
	first, err := PlanV1Migration(base)
	if err != nil {
		t.Fatal(err)
	}
	reversed := base
	reversed.Records = []V1Record{base.Records[2], base.Records[1], base.Records[0]}
	reversed.Cursors = map[string]uint64{"a": 1, "b": 2}
	second, err := PlanV1Migration(reversed)
	if err != nil {
		t.Fatal(err)
	}
	if first.Digest != second.Digest {
		t.Fatalf("digest depends on input order: %s vs %s", first.Digest, second.Digest)
	}
	for i := range first.Records {
		if first.Records[i].Command.RequestID != second.Records[i].Command.RequestID ||
			first.Records[i].Command.ID.String() != second.Records[i].Command.ID.String() {
			t.Fatalf("plan order differs at %d: %+v vs %+v", i, first.Records[i], second.Records[i])
		}
	}
	if first.Records[0].Command.ID.Side != "left" || first.Records[0].Command.ID.Sequence != 1 {
		t.Fatalf("records not deterministically ordered: %+v", first.Records)
	}
	if first.Cursors[0].Name != "a" || first.Frontiers[0].Key != "left/orders/p0" {
		t.Fatalf("maps not sorted: cursors=%+v frontiers=%+v", first.Cursors, first.Frontiers)
	}
}

func TestPS02RepairFramedTail(t *testing.T) {
	dir := t.TempDir()
	path := filepath.Join(dir, "input.wal")
	wal, err := OpenWAL(path)
	if err != nil {
		t.Fatal(err)
	}
	if _, err = wal.Append("command", 1, map[string]int{"n": 1}); err != nil {
		t.Fatal(err)
	}
	if _, err = wal.Append("command", 2, map[string]int{"n": 2}); err != nil {
		t.Fatal(err)
	}
	before, err := os.Stat(path)
	if err != nil {
		t.Fatal(err)
	}

	// A clean file needs no repair.
	if removed, err := RepairFramedTail(path); err != nil || removed != 0 {
		t.Fatalf("clean repair removed=%d err=%v", removed, err)
	}

	// Simulate a crash mid-header of a third frame.
	file, err := os.OpenFile(path, os.O_APPEND|os.O_WRONLY, 0o600)
	if err != nil {
		t.Fatal(err)
	}
	_, _ = file.Write([]byte{0, 0, 0, 0, 0, 0, 0, 9, 1, 2})
	_ = file.Close()
	removed, err := RepairFramedTail(path)
	if err != nil || removed == 0 {
		t.Fatalf("torn tail repair removed=%d err=%v", removed, err)
	}
	after, err := os.Stat(path)
	if err != nil {
		t.Fatal(err)
	}
	if after.Size() != before.Size() {
		t.Fatalf("repair truncated %d bytes, want %d", after.Size(), before.Size())
	}
	reopened, err := OpenWAL(path)
	if err != nil {
		t.Fatalf("repaired wal cannot open: %v", err)
	}
	frames, err := reopened.ReadAll()
	if err != nil || len(frames) != 2 {
		t.Fatalf("frames=%d err=%v", len(frames), err)
	}

	// A complete frame with a bad checksum is corruption and must be rejected,
	// not truncated away.
	bad := &bytes.Buffer{}
	raw := []byte(`{"offset":3}`)
	header := make([]byte, 8)
	binary.BigEndian.PutUint64(header, uint64(len(raw)))
	bad.Write(header)
	bad.Write(make([]byte, 32)) // zero checksum
	bad.Write(raw)
	corrupt, err := os.OpenFile(path, os.O_APPEND|os.O_WRONLY, 0o600)
	if err != nil {
		t.Fatal(err)
	}
	_, _ = corrupt.Write(bad.Bytes())
	_ = corrupt.Close()
	sizeBeforeCorrupt, _ := os.Stat(path)
	if _, err = RepairFramedTail(path); !errors.Is(err, ErrFramedTailCorrupt) {
		t.Fatalf("corrupt frame err=%v want ErrFramedTailCorrupt", err)
	}
	sizeAfterCorrupt, _ := os.Stat(path)
	if sizeAfterCorrupt.Size() != sizeBeforeCorrupt.Size() {
		t.Fatal("corrupt frame was modified")
	}
}

func TestPS02MigrationJournalRoundTrip(t *testing.T) {
	path := filepath.Join(t.TempDir(), MigrationJournalName)
	journal := &MigrationJournal{
		Format: MigrationJournalFormat, SnapshotDigest: strings.Repeat("a", 64),
		Stage: MigrationStageRecords, RecordsTotal: 3, RecordsDone: 1,
		Cursors: map[string]uint64{"sink": 1}, StartedAt: 1, UpdatedAt: 2,
	}
	if err := WriteMigrationJournal(path, journal); err != nil {
		t.Fatal(err)
	}
	got, err := ReadMigrationJournal(path)
	if err != nil {
		t.Fatal(err)
	}
	if got.SnapshotDigest != journal.SnapshotDigest || got.Stage != MigrationStageRecords || got.RecordsDone != 1 {
		t.Fatalf("journal round trip: %+v", got)
	}
	if _, err := ReadMigrationJournal(filepath.Join(t.TempDir(), "missing.json")); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("missing journal err=%v", err)
	}
}
