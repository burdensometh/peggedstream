package runtime

import (
	"encoding/json"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"peggedstream/domain"
	"peggedstream/replay"
)

func testConfig(dir string) Config {
	return Config{DataDir: dir, Contract: "truncate-test", Window: domain.Window{Before: 10, After: 10, LowerInclusive: true, UpperInclusive: true}}
}

func upsert(side domain.Side, source string, seq uint64, key string, eventTime int64, request string) domain.Command {
	return domain.Command{RequestID: request, Kind: domain.Upsert, ID: domain.RecordID{Side: side, Source: source, Partition: "p", Sequence: seq}, Key: key, EventTime: eventTime, Version: 1}
}

func TestCheckpointTruncatesAndReopensWithoutReplay(t *testing.T) {
	dir := filepath.Join(t.TempDir(), "data")
	now := time.Unix(0, 100)
	clock := func() time.Time { return now }
	rt, err := Open(testConfig(dir), clock)
	if err != nil {
		t.Fatal(err)
	}
	right := upsert(domain.Right, "r", 1, "k", 105, "r1")
	left := upsert(domain.Left, "l", 1, "k", 100, "l1")
	if _, err = rt.Ingest(right); err != nil {
		t.Fatal(err)
	}
	if _, err = rt.Ingest(left); err != nil {
		t.Fatal(err)
	}
	consumer := rt.OpenConsumer("sink")
	first, err := rt.Poll("sink", consumer.Generation, 0, 10)
	if err != nil || len(first) != 1 {
		t.Fatalf("first poll batches=%+v err=%v", first, err)
	}
	if err = rt.Ack("sink", consumer.Generation, first[0].ID); err != nil {
		t.Fatal(err)
	}
	report, err := rt.Checkpoint()
	if err != nil {
		t.Fatal(err)
	}
	if !report.Truncated || report.RemovedFrames != 2 || report.RetainFromOffset != 3 {
		t.Fatalf("unexpected checkpoint report %+v", report)
	}
	frames, err := rt.wal.ReadAll()
	if err != nil || len(frames) != 0 {
		t.Fatalf("expected empty retained wal, frames=%+v err=%v", frames, err)
	}
	if rt.wal.BaseOffset() != 3 {
		t.Fatalf("wal base after truncate = %d, want 3", rt.wal.BaseOffset())
	}

	// A new frame after truncation must keep absolute offset numbering.
	if _, err = rt.ApplyFrontier(FrontierCommand{Action: "register", Side: domain.Left, Source: "l", Partition: "p", Generation: 1, Position: 0}); err != nil {
		t.Fatal(err)
	}
	if rt.wal.NextOffset() != 4 {
		t.Fatalf("next offset = %d, want 4", rt.wal.NextOffset())
	}

	reopened, err := Open(testConfig(dir), clock)
	if err != nil {
		t.Fatal(err)
	}
	outputs := reopened.Outputs()
	matches := 0
	for _, out := range outputs {
		if out.Kind == domain.MatchOutput {
			matches++
		}
	}
	if matches != 1 {
		t.Fatalf("recovered match count = %d, outputs=%+v", matches, outputs)
	}
	// Consumer position survived: the generation fence and ack cursor persist,
	// so polling strictly after the acknowledged batch delivers nothing. An
	// acknowledged output must never be redelivered after truncation.
	restoredCursor := uint64(0)
	for _, c := range reopened.outbox.Snapshot().Consumers {
		if c.Name == "sink" {
			restoredCursor = c.AckBatch
		}
	}
	if restoredCursor != first[0].ID {
		t.Fatalf("consumer ack cursor not persisted: got %d want %d", restoredCursor, first[0].ID)
	}
	batches, err := reopened.Poll("sink", consumer.Generation, restoredCursor, 10)
	if err != nil {
		t.Fatal(err)
	}
	if len(batches) != 0 {
		t.Fatalf("acknowledged output replayed after truncation: %+v", batches)
	}
	// A stale generation must still be fenced after restart.
	if _, err = reopened.Poll("sink", consumer.Generation+1, 0, 10); err == nil {
		t.Fatal("stale consumer generation not fenced after restart")
	}
}

func TestPendingRecordSurvivesTruncationAndReopen(t *testing.T) {
	dir := filepath.Join(t.TempDir(), "data")
	now := time.Unix(0, 100)
	rt, err := Open(testConfig(dir), func() time.Time { return now })
	if err != nil {
		t.Fatal(err)
	}
	// A single left record stays pending (no right side within window yet).
	if _, err = rt.Ingest(upsert(domain.Left, "l", 1, "k", 100, "l1")); err != nil {
		t.Fatal(err)
	}
	report, err := rt.Checkpoint()
	if err != nil {
		t.Fatal(err)
	}
	if !report.Truncated {
		t.Fatalf("pending record blocked safe truncation: %+v", report)
	}
	reopened, err := Open(testConfig(dir), func() time.Time { return now })
	if err != nil {
		t.Fatal(err)
	}
	pending := reopened.joiner.Snapshot().Pending
	if len(pending) != 1 {
		t.Fatalf("pending records lost after truncation: %+v", pending)
	}
	// The opposite record arriving after reopen still matches the sealed input.
	if _, err = reopened.Ingest(upsert(domain.Right, "r", 1, "k", 105, "r1")); err != nil {
		t.Fatal(err)
	}
	matches := 0
	for _, out := range reopened.Outputs() {
		if out.Kind == domain.MatchOutput {
			matches++
		}
	}
	if matches != 1 {
		t.Fatalf("post-reopen match count = %d", matches)
	}
}

func TestCheckpointWrittenBeforeTruncateCrashReopens(t *testing.T) {
	dir := filepath.Join(t.TempDir(), "data")
	now := time.Unix(0, 100)
	rt, err := Open(testConfig(dir), func() time.Time { return now })
	if err != nil {
		t.Fatal(err)
	}
	// A matched pair produces one durable output batch (HWM becomes 1).
	if _, err = rt.Ingest(upsert(domain.Right, "r", 1, "k", 105, "r1")); err != nil {
		t.Fatal(err)
	}
	if _, err = rt.Ingest(upsert(domain.Left, "l", 1, "k", 100, "l1")); err != nil {
		t.Fatal(err)
	}
	if hwm := rt.outbox.DurableHighWatermark(); hwm != 1 {
		t.Fatalf("precondition outbox hwm = %d, want 1", hwm)
	}
	// Simulate a crash in the window after a durable checkpoint lands but
	// before the physical truncation rename. The checkpoint claims offset 1 is
	// covered, while the on-disk WAL still holds both frames untouched.
	fullState := State{Gate: rt.gate.Snapshot(), Index: rt.index.Snapshot(), Frontier: rt.frontiers.Snapshot(), Join: rt.joiner.Snapshot(), Outbox: rt.outbox.Snapshot(), Evidence: rt.evidence.Snapshot()}
	raw, err := json.Marshal(fullState)
	if err != nil {
		t.Fatal(err)
	}
	boundaries, err := rt.buildBoundariesLocked()
	if err != nil {
		t.Fatal(err)
	}
	// Model a checkpoint that landed after only the first frame: keep the
	// boundary internally consistent at offset 1.
	boundaries.InputWALOffset = 1
	for i := range boundaries.Inputs {
		if boundaries.Inputs[i].LastWALOffset > 1 {
			boundaries.Inputs[i].LastWALOffset = 1
		}
	}
	if err = replay.WriteCheckpoint(filepath.Join(dir, "checkpoint.json"), replay.Checkpoint{Format: replay.FormatV2, WALOffset: 1, CreatedAt: now.UnixNano(), State: raw, Boundaries: boundaries}); err != nil {
		t.Fatal(err)
	}
	reopened, err := Open(testConfig(dir), func() time.Time { return now })
	if err != nil {
		t.Fatal(err)
	}
	// The durable output survives from the outbox WAL; replaying frame 2 finds
	// its output already durable and never re-commits it (no duplicate batch).
	if hwm := reopened.outbox.DurableHighWatermark(); hwm != 1 {
		t.Fatalf("outbox hwm after checkpoint-only crash = %d, want 1", hwm)
	}
	if !reopened.outbox.ContainsOutput(firstOutputID(rt)) {
		t.Fatal("durable output not reconciled after checkpoint-only crash")
	}
	recovered, err := reopened.wal.ReadAll()
	if err != nil || len(recovered) != 2 || recovered[0].Offset != 1 || recovered[1].Offset != 2 {
		t.Fatalf("wal should still hold both frames, frames=%+v err=%v", recovered, err)
	}
}

func firstOutputID(rt *Runtime) string {
	for _, out := range rt.Outputs() {
		return out.ID
	}
	return ""
}

func TestLaggingProofRetainsPrefixWithReason(t *testing.T) {
	dir := filepath.Join(t.TempDir(), "data")
	now := time.Unix(0, 100)
	rt, err := Open(testConfig(dir), func() time.Time { return now })
	if err != nil {
		t.Fatal(err)
	}
	if _, err = rt.Ingest(upsert(domain.Right, "r", 1, "k", 105, "r1")); err != nil {
		t.Fatal(err)
	}
	// Tamper with the durable checkpoint so its output proof claims a batch
	// that the outbox never persisted: the gate must refuse truncation and
	// return an actionable reason rather than dropping the producing frame.
	boundaries, err := rt.buildBoundariesLocked()
	if err != nil {
		t.Fatal(err)
	}
	boundaries.Outputs.LastBatchID = 99
	state := State{Gate: rt.gate.Snapshot(), Index: rt.index.Snapshot(), Frontier: rt.frontiers.Snapshot(), Join: rt.joiner.Snapshot(), Outbox: rt.outbox.Snapshot(), Evidence: rt.evidence.Snapshot()}
	raw, _ := json.Marshal(state)
	checkpointPath := filepath.Join(dir, "checkpoint.json")
	if err = replay.WriteCheckpoint(checkpointPath, replay.Checkpoint{Format: replay.FormatV2, WALOffset: boundaries.InputWALOffset, CreatedAt: now.UnixNano(), State: raw, Boundaries: boundaries}); err != nil {
		t.Fatal(err)
	}
	_, err = Open(testConfig(dir), func() time.Time { return now })
	if err == nil || !strings.Contains(err.Error(), "durable outbox") {
		t.Fatalf("expected durable-outbox gate error, got %v", err)
	}
	// The input frame must still be present: nothing was truncated.
	if frames, readErr := rt.wal.ReadAll(); readErr != nil || len(frames) != 1 {
		t.Fatalf("frame lost on rejected gate: frames=%+v err=%v", frames, readErr)
	}
}

func TestMissingCheckpointWithAdvancedWALBaseIsRejected(t *testing.T) {
	dir := filepath.Join(t.TempDir(), "data")
	now := time.Unix(0, 100)
	rt, err := Open(testConfig(dir), func() time.Time { return now })
	if err != nil {
		t.Fatal(err)
	}
	if _, err = rt.Ingest(upsert(domain.Right, "r", 1, "k", 105, "r1")); err != nil {
		t.Fatal(err)
	}
	if _, err = rt.Checkpoint(); err != nil {
		t.Fatal(err)
	}
	// Remove the checkpoint while the WAL base already advanced past offset 1.
	if err = os.Remove(filepath.Join(dir, "checkpoint.json")); err != nil {
		t.Fatal(err)
	}
	_, err = Open(testConfig(dir), func() time.Time { return now })
	if err == nil || !strings.Contains(err.Error(), "requires a checkpoint covering the missing input prefix") {
		t.Fatalf("expected missing-prefix error, got %v", err)
	}
}

func TestRepeatedCheckpointAfterFullTruncationReopens(t *testing.T) {
	dir := filepath.Join(t.TempDir(), "data")
	now := time.Unix(0, 100)
	clock := func() time.Time { return now }
	rt, err := Open(testConfig(dir), clock)
	if err != nil {
		t.Fatal(err)
	}
	if _, err = rt.Ingest(upsert(domain.Right, "r", 1, "k", 105, "r1")); err != nil {
		t.Fatal(err)
	}
	if _, err = rt.Ingest(upsert(domain.Left, "l", 1, "k", 100, "l1")); err != nil {
		t.Fatal(err)
	}
	first, err := rt.Checkpoint()
	if err != nil || !first.Truncated {
		t.Fatalf("first checkpoint=%+v err=%v", first, err)
	}
	// Reopen from a fully truncated WAL, then checkpoint again with no new
	// frames. The empty WAL must not reset the covered offset or lose the
	// partitions' frame offsets.
	rt2, err := Open(testConfig(dir), clock)
	if err != nil {
		t.Fatal(err)
	}
	second, err := rt2.Checkpoint()
	if err != nil {
		t.Fatalf("second checkpoint on empty retained wal failed: %v", err)
	}
	if second.RetainReason != "" || second.Truncated {
		t.Fatalf("unexpected second report %+v", second)
	}
	// Reopen again: monotonic coverage must keep the base offset valid rather
	// than reporting a missing prefix.
	if _, err = Open(testConfig(dir), clock); err != nil {
		t.Fatalf("reopen after repeated checkpoint failed: %v", err)
	}
	// Gate sequences and the durable output survive two truncation cycles.
	rt3, err := Open(testConfig(dir), clock)
	if err != nil {
		t.Fatal(err)
	}
	if got := rt3.gate.Snapshot().LastSequence["right/r/p"]; got != 1 {
		t.Fatalf("gate sequence after two cycles = %d, want 1", got)
	}
	matches := 0
	for _, out := range rt3.Outputs() {
		if out.Kind == domain.MatchOutput {
			matches++
		}
	}
	if matches != 1 {
		t.Fatalf("match count after two cycles = %d", matches)
	}
}

func TestSecondCheckpointTruncatesTailIncrementally(t *testing.T) {
	dir := filepath.Join(t.TempDir(), "data")
	now := time.Unix(0, 100)
	rt, err := Open(testConfig(dir), func() time.Time { return now })
	if err != nil {
		t.Fatal(err)
	}
	for i := uint64(1); i <= 2; i++ {
		if _, err = rt.Ingest(upsert(domain.Right, "r", i, "k", int64(100+i), "r"+string(rune('0'+i)))); err != nil {
			t.Fatal(err)
		}
	}
	first, err := rt.Checkpoint()
	if err != nil {
		t.Fatal(err)
	}
	if !first.Truncated || first.RetainFromOffset != 3 {
		t.Fatalf("first report %+v", first)
	}
	if _, err = rt.Ingest(upsert(domain.Right, "r", 3, "k2", 200, "r3")); err != nil {
		t.Fatal(err)
	}
	second, err := rt.Checkpoint()
	if err != nil {
		t.Fatal(err)
	}
	if !second.Truncated || second.RemovedFrames != 1 || second.RetainFromOffset != 4 {
		t.Fatalf("second report %+v", second)
	}
	if base := rt.wal.BaseOffset(); base != 4 {
		t.Fatalf("wal base = %d, want 4", base)
	}
	reopened, err := Open(testConfig(dir), func() time.Time { return now })
	if err != nil {
		t.Fatal(err)
	}
	if len(reopened.gate.Snapshot().LastSequence) == 0 {
		t.Fatal("gate sequences not recovered")
	}
}
