package runtime

import (
	"errors"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"peggedstream/domain"
	"peggedstream/replay"
)

func ps02FixturePath(t *testing.T) string {
	t.Helper()
	path := filepath.Join("..", "testdata", "v1", "representative.json")
	if _, err := os.Stat(path); err != nil {
		t.Fatalf("fixture missing at %s: %v", path, err)
	}
	return path
}

func ps02Config(dir string) Config {
	return Config{
		DataDir:  dir,
		Contract: "bounded-v1",
		Window:   domain.Window{Before: 30, After: 30, LowerInclusive: true, UpperInclusive: true},
	}
}

func ps02Clock() Clock {
	now := time.Unix(0, 1_700_000_000_000_000_000)
	return func() time.Time { return now }
}

func ps02ExpectedMatchID() string {
	left := domain.RecordRef{ID: domain.RecordID{Side: domain.Left, Source: "orders", Partition: "p0", Sequence: 1}, Version: 1}
	right := domain.RecordRef{ID: domain.RecordID{Side: domain.Right, Source: "payments", Partition: "p0", Sequence: 1}, Version: 1}
	return domain.StableOutputID(domain.MatchOutput, &left, &right, "bounded-v1")
}

func ps02WALFrameCount(t *testing.T, dir string) int {
	t.Helper()
	wal, err := replay.OpenWAL(filepath.Join(dir, "input.wal"))
	if err != nil {
		t.Fatalf("open wal: %v", err)
	}
	frames, err := wal.ReadAll()
	if err != nil {
		t.Fatalf("read wal: %v", err)
	}
	return len(frames)
}

func TestPS02MigrateRepresentativeReopensWithOriginalMeaning(t *testing.T) {
	dir := filepath.Join(t.TempDir(), "data")
	cfg := ps02Config(dir)
	clock := ps02Clock()
	expectedID := ps02ExpectedMatchID()

	report, err := MigrateV1(cfg, MigrateOptions{SnapshotPath: ps02FixturePath(t), Clock: clock})
	if err != nil {
		t.Fatalf("MigrateV1: %v", err)
	}
	if !report.Completed || report.Resumed {
		t.Fatalf("unexpected report: completed=%v resumed=%v", report.Completed, report.Resumed)
	}
	if report.Records != 2 || report.Frontiers != 2 || report.Cursors["settlement"] != 1 {
		t.Fatalf("report counts wrong: %+v", report)
	}
	if len(report.Outputs) != 1 || report.Outputs[0].ID != expectedID || report.Outputs[0].Kind != domain.MatchOutput {
		t.Fatalf("reconstructed outputs=%+v expected %s", report.Outputs, expectedID)
	}
	if len(report.Batches) != 1 || report.Batches[0].ID != 1 || len(report.Batches[0].Events) != 1 {
		t.Fatalf("batches=%+v", report.Batches)
	}
	// Provenance explains both versioned input sources.
	if len(report.Provenance) != 1 || len(report.Provenance[0].Inputs) != 2 {
		t.Fatalf("provenance=%+v", report.Provenance)
	}
	for _, name := range []string{"input.wal", "outbox.wal", "checkpoint.json", replay.MigrationJournalName} {
		if info, err := os.Stat(filepath.Join(dir, name)); err != nil || info.Size() == 0 {
			t.Fatalf("artifact %s missing/empty: %v", name, err)
		}
	}

	// Reopen exactly as the serving process would.
	rt, err := Open(cfg, clock)
	if err != nil {
		t.Fatalf("reopen: %v", err)
	}
	outputs := rt.Outputs()
	var matches []domain.Output
	for _, out := range outputs {
		if out.Kind == domain.MatchOutput {
			matches = append(matches, out)
		}
	}
	if len(matches) != 1 || matches[0].ID != expectedID {
		t.Fatalf("reopened outputs=%+v", outputs)
	}

	leftRef := "left/orders/p0/00000000000000000001@1"
	rightRef := "right/payments/p0/00000000000000000001@1"
	if edges := rt.Evidence(expectedID); len(edges) != 2 {
		t.Fatalf("output evidence=%+v", edges)
	}
	if edges := rt.Evidence(leftRef); len(edges) != 1 || edges[0].To != expectedID {
		t.Fatalf("left evidence=%+v", edges)
	}
	if edges := rt.Evidence(rightRef); len(edges) != 1 || edges[0].To != expectedID {
		t.Fatalf("right evidence=%+v", edges)
	}

	// Frontiers keep their positions and generation.
	parts := rt.frontiers.Snapshot().Partitions
	left := parts["left/orders/p0"]
	right := parts["right/payments/p0"]
	if left.Generation != 1 || left.Position != 130 || right.Generation != 1 || right.Position != 138 {
		t.Fatalf("frontiers not preserved: left=%+v right=%+v", left, right)
	}

	// Consumer cursor keeps its numeric meaning at generation 1.
	consumer := rt.outbox.Snapshot().Consumers["settlement"]
	if consumer.Name != "settlement" || consumer.Generation != 1 || consumer.AckBatch != 1 {
		t.Fatalf("cursor not preserved: %+v", consumer)
	}
	batches, err := rt.Poll("settlement", 1, 0, 10)
	if err != nil || len(batches) != 1 || batches[0].ID != 1 || batches[0].Events[0].ID != expectedID {
		t.Fatalf("poll gen1: batches=%+v err=%v", batches, err)
	}
	if later, err := rt.Poll("settlement", 1, 1, 10); err != nil || len(later) != 0 {
		t.Fatalf("poll after cursor=1 should be empty: %+v err=%v", later, err)
	}
	if err := rt.Ack("settlement", 1, 1); err != nil {
		t.Fatalf("ack preserved cursor: %v", err)
	}
	// The migrated identity can still accept a current-format amendment:
	// exactly one active version remains before the amendment, and the new
	// version proceeds through the normal retract+replace batch.
	amend := domain.Command{
		RequestID: "post-migration-amend-1", Kind: domain.Upsert,
		ID:  domain.RecordID{Side: domain.Left, Source: "orders", Partition: "p0", Sequence: 1},
		Key: "acct-7", EventTime: 100, Version: 2,
		Payload: map[string]string{"order": "o-1-v2"},
	}
	batch, err := rt.Ingest(amend)
	if err != nil {
		t.Fatalf("post-migration amendment: %v", err)
	}
	if len(batch.Events) != 2 || batch.Events[0].Kind != domain.RetractOutput || batch.Events[1].Kind != domain.MatchOutput {
		t.Fatalf("amendment batch=%+v", batch.Events)
	}
}

func TestPS02MigrateRetryIsIdempotent(t *testing.T) {
	dir := filepath.Join(t.TempDir(), "data")
	cfg := ps02Config(dir)
	clock := ps02Clock()
	fixture := ps02FixturePath(t)

	first, err := MigrateV1(cfg, MigrateOptions{SnapshotPath: fixture, Clock: clock})
	if err != nil {
		t.Fatal(err)
	}
	if !first.Completed {
		t.Fatal("first migration did not complete")
	}
	framesAfterFirst := ps02WALFrameCount(t, dir)
	if framesAfterFirst != 4 {
		t.Fatalf("expected 4 wal frames, got %d", framesAfterFirst)
	}

	second, err := MigrateV1(cfg, MigrateOptions{SnapshotPath: fixture, Clock: clock})
	if err != nil {
		t.Fatalf("retry migration: %v", err)
	}
	if !second.Resumed || !second.Completed {
		t.Fatalf("second report should be resumed+completed: %+v", second)
	}
	if frames := ps02WALFrameCount(t, dir); frames != framesAfterFirst {
		t.Fatalf("retry appended wal frames: %d vs %d", frames, framesAfterFirst)
	}
	rt, err := Open(cfg, clock)
	if err != nil {
		t.Fatal(err)
	}
	if len(rt.outbox.Snapshot().Batches) != 1 {
		t.Fatalf("retry duplicated batches: %+v", rt.outbox.Snapshot().Batches)
	}
	if !rt.outbox.ContainsOutput(ps02ExpectedMatchID()) {
		t.Fatal("migrated output missing after retry")
	}
	matchCount := 0
	for _, out := range rt.Outputs() {
		if out.Kind == domain.MatchOutput {
			matchCount++
		}
	}
	if matchCount != 1 {
		t.Fatalf("retry duplicated outputs: %d matches", matchCount)
	}
	journal, err := replay.ReadMigrationJournal(filepath.Join(dir, replay.MigrationJournalName))
	if err != nil || journal.Stage != replay.MigrationStageDone {
		t.Fatalf("journal=%+v err=%v", journal, err)
	}
}

func TestPS02MigrateInterruptedAtBoundaryResumesWithoutDuplicates(t *testing.T) {
	dir := filepath.Join(t.TempDir(), "data")
	cfg := ps02Config(dir)
	clock := ps02Clock()
	fixture := ps02FixturePath(t)

	// Interrupt after the first record's durable boundary, before the rest.
	hooks := &MigrationHooks{RecordStep: func(done, total int) error {
		if done == 1 {
			return errors.New("simulated process interruption")
		}
		return nil
	}}
	if _, err := MigrateV1(cfg, MigrateOptions{SnapshotPath: fixture, Clock: clock, Hooks: hooks}); err == nil ||
		!strings.Contains(err.Error(), "simulated process interruption") {
		t.Fatalf("expected hook interruption, got %v", err)
	}
	journal, err := replay.ReadMigrationJournal(filepath.Join(dir, replay.MigrationJournalName))
	if err != nil {
		t.Fatal(err)
	}
	if journal.Stage != replay.MigrationStageRecords || journal.RecordsDone != 1 {
		t.Fatalf("journal did not record boundary: %+v", journal)
	}
	if frames := ps02WALFrameCount(t, dir); frames != 1 {
		t.Fatalf("expected exactly 1 durable frame before interruption, got %d", frames)
	}
	if _, err := os.Stat(filepath.Join(dir, "checkpoint.json")); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("checkpoint must not exist before completion, stat err=%v", err)
	}

	// Retry the migration with no fault hook.
	report, err := MigrateV1(cfg, MigrateOptions{SnapshotPath: fixture, Clock: clock})
	if err != nil {
		t.Fatalf("resume migration: %v", err)
	}
	if !report.Completed {
		t.Fatal("resumed migration not completed")
	}
	if frames := ps02WALFrameCount(t, dir); frames != 4 {
		t.Fatalf("expected 4 frames after resume, got %d", frames)
	}
	rt, err := Open(cfg, clock)
	if err != nil {
		t.Fatalf("reopen after resume: %v", err)
	}
	if len(rt.outbox.Snapshot().Batches) != 1 {
		t.Fatalf("interrupted retry duplicated batches: %+v", rt.outbox.Snapshot().Batches)
	}
	var matches int
	for _, out := range rt.Outputs() {
		if out.Kind == domain.MatchOutput {
			matches++
			if out.ID != ps02ExpectedMatchID() {
				t.Fatalf("output identity changed after resume: %s", out.ID)
			}
		}
	}
	if matches != 1 {
		t.Fatalf("expected exactly one match after resume, got %d", matches)
	}
	consumer := rt.outbox.Snapshot().Consumers["settlement"]
	if consumer.AckBatch != 1 || consumer.Generation != 1 {
		t.Fatalf("cursor wrong after resume: %+v", consumer)
	}
}

func TestPS02MigrateRepairsTornTailThenResumes(t *testing.T) {
	dir := filepath.Join(t.TempDir(), "data")
	cfg := ps02Config(dir)
	clock := ps02Clock()
	fixture := ps02FixturePath(t)

	hooks := &MigrationHooks{RecordStep: func(done, total int) error {
		if done == 1 {
			return errors.New("crash")
		}
		return nil
	}}
	if _, err := MigrateV1(cfg, MigrateOptions{SnapshotPath: fixture, Clock: clock, Hooks: hooks}); err == nil {
		t.Fatal("expected interrupted migration")
	}
	// Simulate a torn append of the next WAL frame (partial header+checksum).
	walPath := filepath.Join(dir, "input.wal")
	file, err := os.OpenFile(walPath, os.O_APPEND|os.O_WRONLY, 0o600)
	if err != nil {
		t.Fatal(err)
	}
	_, _ = file.Write([]byte{0, 0, 0, 0, 0, 0, 0, 9, 1, 2})
	_ = file.Close()
	if _, err := replay.OpenWAL(walPath); err == nil {
		t.Fatal("precondition: torn wal should fail to open")
	}

	report, err := MigrateV1(cfg, MigrateOptions{SnapshotPath: fixture, Clock: clock})
	if err != nil {
		t.Fatalf("resume with torn tail: %v", err)
	}
	if !report.Completed {
		t.Fatal("not completed")
	}
	if frames := ps02WALFrameCount(t, dir); frames != 4 {
		t.Fatalf("expected 4 intact frames, got %d", frames)
	}
	rt, err := Open(cfg, clock)
	if err != nil {
		t.Fatal(err)
	}
	if len(rt.outbox.Snapshot().Batches) != 1 {
		t.Fatalf("torn-tail resume duplicated batches: %+v", rt.outbox.Snapshot().Batches)
	}
}

func TestPS02MigrateRepairsTornOutboxTailThenResumes(t *testing.T) {
	dir := filepath.Join(t.TempDir(), "data")
	cfg := ps02Config(dir)
	clock := ps02Clock()
	fixture := ps02FixturePath(t)

	// Complete a migration so outbox.wal holds the durable match batch.
	if _, err := MigrateV1(cfg, MigrateOptions{SnapshotPath: fixture, Clock: clock}); err != nil {
		t.Fatal(err)
	}
	outboxPath := filepath.Join(dir, "outbox.wal")
	// Append a torn partial frame as if a later batch append was interrupted.
	file, err := os.OpenFile(outboxPath, os.O_APPEND|os.O_WRONLY, 0o600)
	if err != nil {
		t.Fatal(err)
	}
	_, _ = file.Write([]byte{0, 0, 0, 0, 0, 0, 0, 20, 7, 7})
	_ = file.Close()

	// Retry migration; the torn outbox tail must be repaired and the
	// existing batch must not be duplicated.
	report, err := MigrateV1(cfg, MigrateOptions{SnapshotPath: fixture, Clock: clock})
	if err != nil {
		t.Fatalf("resume with torn outbox tail: %v", err)
	}
	if !report.Completed {
		t.Fatal("not completed")
	}
	rt, err := Open(cfg, clock)
	if err != nil {
		t.Fatal(err)
	}
	if len(rt.outbox.Snapshot().Batches) != 1 {
		t.Fatalf("torn outbox resume duplicated/lost batches: %+v", rt.outbox.Snapshot().Batches)
	}
	if !rt.outbox.ContainsOutput(ps02ExpectedMatchID()) {
		t.Fatal("match output missing after outbox repair")
	}
}

func TestPS02MigrateRejectsBadSnapshotAndBusyDirectory(t *testing.T) {
	bad := [][]byte{
		[]byte("{not json"),
		[]byte(`{"format":"peggedstream-v2","records":[]}`),
		[]byte(`{"format":"peggedstream-v1","records":[{"side":"left","source":"s","partition":"p","sequence":1,"timestamp":1}]}`), // missing key
	}
	for i, raw := range bad {
		dir := filepath.Join(t.TempDir(), "data")
		c := ps02Config(dir)
		_, err := MigrateV1(c, MigrateOptions{Raw: raw, Clock: ps02Clock()})
		if !errors.Is(err, replay.ErrV1Snapshot) {
			t.Fatalf("case %d: expected ErrV1Snapshot, got %v", i, err)
		}
		if _, statErr := os.Stat(dir); !errors.Is(statErr, os.ErrNotExist) {
			t.Fatalf("case %d: rejected snapshot must not create data dir, stat=%v", i, statErr)
		}
	}

	// A directory that already holds current-format state without a journal
	// must be refused rather than mixed.
	busy := filepath.Join(t.TempDir(), "data")
	if err := os.MkdirAll(busy, 0o755); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(busy, "checkpoint.json"), []byte(`{"format":1}`), 0o600); err != nil {
		t.Fatal(err)
	}
	_, err := MigrateV1(ps02Config(busy), MigrateOptions{Raw: ps02FixtureRawForTest(t), Clock: ps02Clock()})
	if !errors.Is(err, ErrMigrationTargetBusy) {
		t.Fatalf("busy dir err=%v want ErrMigrationTargetBusy", err)
	}

	// A journal bound to another snapshot digest must block migration.
	dir := filepath.Join(t.TempDir(), "data")
	c := ps02Config(dir)
	if _, err := MigrateV1(c, MigrateOptions{SnapshotPath: ps02FixturePath(t), Clock: ps02Clock()}); err != nil {
		t.Fatal(err)
	}
	other := replay.V1Snapshot{
		Format:    replay.V1Format,
		Records:   []replay.V1Record{{Side: "left", Source: "other", Partition: "p0", Sequence: 1, Key: "k", Timestamp: 1}},
		Frontiers: map[string]int64{},
		Cursors:   map[string]uint64{},
	}
	raw, err := replay.EncodeV1(other)
	if err != nil {
		t.Fatal(err)
	}
	_, err = MigrateV1(c, MigrateOptions{Raw: raw, Clock: ps02Clock()})
	if !errors.Is(err, ErrMigrationDigestMismatch) {
		t.Fatalf("digest mismatch err=%v want ErrMigrationDigestMismatch", err)
	}
}

func ps02FixtureRawForTest(t *testing.T) []byte {
	t.Helper()
	raw, err := os.ReadFile(ps02FixturePath(t))
	if err != nil {
		t.Fatal(err)
	}
	return raw
}

func TestPS02MigrateReconstructsUnmatchedSealAndCursor(t *testing.T) {
	dir := filepath.Join(t.TempDir(), "data")
	cfg := Config{DataDir: dir, Contract: "seal-test", Window: domain.Window{Before: 10, After: 10, LowerInclusive: true, UpperInclusive: true}}
	snapshot := replay.V1Snapshot{
		Format: replay.V1Format,
		Records: []replay.V1Record{{
			Side: "left", Source: "orders", Partition: "p0", Sequence: 1,
			Key: "k", Timestamp: 100, Payload: map[string]string{"order": "o-1"},
		}},
		// Right frontier at 111 proves the left record's window
		// (100 + after=10 == 110, inclusive endpoint at 110) is closed.
		Frontiers: map[string]int64{"right/payments/p0": 111},
		Cursors:   map[string]uint64{"sink": 1},
	}
	report, err := MigrateV1Snapshot(cfg, snapshot)
	if err != nil {
		t.Fatalf("migrate: %v", err)
	}
	if len(report.Outputs) != 1 || report.Outputs[0].Kind != domain.UnmatchedOutput {
		t.Fatalf("outputs=%+v", report.Outputs)
	}
	leftRef := domain.RecordRef{ID: domain.RecordID{Side: domain.Left, Source: "orders", Partition: "p0", Sequence: 1}, Version: 1}
	wantID := domain.StableOutputID(domain.UnmatchedOutput, &leftRef, nil, "seal-test")
	if report.Outputs[0].ID != wantID {
		t.Fatalf("unmatched id=%s want %s", report.Outputs[0].ID, wantID)
	}
	if len(report.Provenance) == 0 || len(report.Provenance[0].Inputs) != 1 || report.Provenance[0].Inputs[0] != leftRef.String() {
		t.Fatalf("provenance=%+v", report.Provenance)
	}

	rt, err := Open(cfg, ps02Clock())
	if err != nil {
		t.Fatal(err)
	}
	if edges := rt.Evidence(wantID); len(edges) != 1 || edges[0].From != leftRef.String() || edges[0].Kind != "produced" {
		t.Fatalf("unmatched evidence=%+v", edges)
	}
	consumer := rt.outbox.Snapshot().Consumers["sink"]
	if consumer.AckBatch != 1 || consumer.Generation != 1 {
		t.Fatalf("cursor=%+v", consumer)
	}
	batches, err := rt.Poll("sink", 1, 0, 10)
	if err != nil || len(batches) != 1 || batches[0].Events[0].ID != wantID {
		t.Fatalf("poll=%+v err=%v", batches, err)
	}
}

func TestPS02RuntimeMigrateV1Live(t *testing.T) {
	dir := filepath.Join(t.TempDir(), "data")
	cfg := ps02Config(dir)
	rt, err := Open(cfg, ps02Clock())
	if err != nil {
		t.Fatal(err)
	}
	report, err := rt.MigrateV1(ps02FixtureRawForTest(t))
	if err != nil {
		t.Fatalf("live migrate: %v", err)
	}
	if !report.Completed || rt.MigrationStatus() != report {
		t.Fatal("migration status not stored")
	}
	if len(rt.Outputs()) != 1 {
		t.Fatalf("live runtime should serve migrated output immediately: %+v", rt.Outputs())
	}
	batches, err := rt.Poll("settlement", 1, 0, 10)
	if err != nil || len(batches) != 1 {
		t.Fatalf("live cursor poll: batches=%+v err=%v", batches, err)
	}
	// The checkpoint written by migration lets a fresh process reopen.
	reopened, err := Open(cfg, ps02Clock())
	if err != nil {
		t.Fatal(err)
	}
	if len(reopened.Outputs()) != 1 {
		t.Fatalf("reopened live-migrated store outputs=%+v", reopened.Outputs())
	}
}
