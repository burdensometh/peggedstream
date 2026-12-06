package runtime

import (
	"errors"
	"path/filepath"
	"peggedstream/domain"
	"peggedstream/ingest"
	"sort"
	"testing"
	"time"
)

func TestRuntimeCheckpointAndWALTailRecovery(t *testing.T) {
	dir := filepath.Join(t.TempDir(), "data")
	now := time.Unix(0, 100)
	clock := func() time.Time { return now }
	config := Config{DataDir: dir, Contract: "test", Window: domain.Window{Before: 10, After: 10, LowerInclusive: true, UpperInclusive: true}}
	rt, err := Open(config, clock)
	if err != nil {
		t.Fatal(err)
	}
	right := domain.Command{RequestID: "r1", Kind: domain.Upsert, ID: domain.RecordID{Side: domain.Right, Source: "r", Partition: "p", Sequence: 1}, Key: "k", EventTime: 105, Version: 1}
	left := domain.Command{RequestID: "l1", Kind: domain.Upsert, ID: domain.RecordID{Side: domain.Left, Source: "l", Partition: "p", Sequence: 1}, Key: "k", EventTime: 100, Version: 1}
	if _, err = rt.Ingest(right); err != nil {
		t.Fatal(err)
	}
	if _, err = rt.Checkpoint(); err != nil {
		t.Fatal(err)
	}
	now = time.Unix(0, 200)
	batch, err := rt.Ingest(left)
	if err != nil || len(batch.Events) != 1 {
		t.Fatalf("batch=%+v err=%v", batch, err)
	}
	for _, record := range []domain.Record{domain.RecordFromCommand(left), domain.RecordFromCommand(right)} {
		if edges := rt.Evidence(domain.Ref(record).String()); len(edges) != 1 || edges[0].To != batch.Events[0].ID {
			t.Fatalf("missing input evidence for %s: %+v", domain.Ref(record).String(), edges)
		}
	}
	reopened, err := Open(config, clock)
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
		t.Fatalf("recovered outputs %+v", outputs)
	}
	consumer := reopened.OpenConsumer("sink")
	batches, err := reopened.Poll("sink", consumer.Generation, 0, 10)
	if err != nil || len(batches) != 1 {
		t.Fatalf("batches=%+v err=%v", batches, err)
	}
}

func command(request string, side domain.Side, source string, sequence, version uint64, event int64) domain.Command {
	return domain.Command{RequestID: request, Kind: domain.Upsert, ID: domain.RecordID{Side: side, Source: source, Partition: "p", Sequence: sequence}, Key: "k", EventTime: event, Version: version}
}

func outputIDs(outputs []domain.Output) []string {
	ids := make([]string, 0, len(outputs))
	for _, output := range outputs {
		ids = append(ids, output.ID)
	}
	sort.Strings(ids)
	return ids
}

func TestRuntimePauseWindowChangeResumeAndReopen(t *testing.T) {
	dir := filepath.Join(t.TempDir(), "data")
	now := time.Unix(0, 100)
	clock := func() time.Time { return now }
	config := Config{DataDir: dir, Contract: "test", Window: domain.Window{Before: 10, After: 10, LowerInclusive: true, UpperInclusive: true}}
	rt, err := Open(config, clock)
	if err != nil {
		t.Fatal(err)
	}
	frontierOf := func(action string, side domain.Side, source string, position int64) {
		t.Helper()
		if _, err := rt.ApplyFrontier(FrontierCommand{Action: action, Side: side, Source: source, Partition: "p", Generation: 1, Position: position}); err != nil {
			t.Fatal(err)
		}
	}
	frontierOf("register", domain.Left, "l", 0)
	frontierOf("register", domain.Right, "r", 0)
	if _, err = rt.Ingest(command("r1", domain.Right, "r", 1, 1, 105)); err != nil {
		t.Fatal(err)
	}
	batch, err := rt.Ingest(command("l1", domain.Left, "l", 1, 1, 100))
	if err != nil || len(batch.Events) != 1 {
		t.Fatalf("first match batch=%+v err=%v", batch, err)
	}
	firstMatch := batch.Events[0].ID
	if _, err = rt.Ingest(command("l2", domain.Left, "l", 2, 1, 200)); err != nil {
		t.Fatal(err)
	}
	if _, err = rt.Ingest(command("r2", domain.Right, "r", 2, 1, 185)); err != nil {
		t.Fatal(err)
	}
	newWindow := domain.Window{Before: 20, After: 4, LowerInclusive: true, UpperInclusive: true}
	if _, err = rt.ChangeWindow(newWindow); !errors.Is(err, ErrPublicationNotPaused) {
		t.Fatalf("window change without pause err=%v", err)
	}
	if err = rt.Pause(); err != nil {
		t.Fatal(err)
	}
	if _, err = rt.Ingest(command("l3", domain.Left, "l", 3, 1, 145)); !errors.Is(err, ErrPublicationPaused) {
		t.Fatalf("ingest while paused err=%v", err)
	}
	if _, err = rt.ApplyFrontier(FrontierCommand{Action: "advance", Side: domain.Left, Source: "l", Partition: "p", Generation: 1, Position: 50}); !errors.Is(err, ErrPublicationPaused) {
		t.Fatalf("frontier while paused err=%v", err)
	}
	result, err := rt.ChangeWindow(newWindow)
	if err != nil {
		t.Fatal(err)
	}
	if result.EffectiveOffset == 0 || len(result.Batch.Events) != 2 {
		t.Fatalf("switch result %+v", result)
	}
	if result.Batch.Events[0].Kind != domain.RetractOutput || result.Batch.Events[0].Retracts != firstMatch {
		t.Fatalf("switch retraction %+v", result.Batch.Events[0])
	}
	if result.Batch.Events[1].Kind != domain.MatchOutput || result.Batch.Events[1].ID == firstMatch {
		t.Fatalf("switch rematch %+v", result.Batch.Events[1])
	}
	status := rt.Status()
	if !status.Paused || status.Window != newWindow || status.WindowEffective != result.EffectiveOffset {
		t.Fatalf("status %+v", status)
	}
	if err = rt.Resume(); err != nil {
		t.Fatal(err)
	}
	// Replays of pre-switch commands must not republish under the new rules.
	if batch, err = rt.Ingest(command("r1", domain.Right, "r", 1, 1, 105)); err != nil || batch.ID != 0 {
		t.Fatalf("replayed command batch=%+v err=%v", batch, err)
	}
	stale := command("l1-replayed", domain.Left, "l", 1, 1, 100)
	if _, err = rt.Ingest(stale); !errors.Is(err, ingest.ErrStaleVersion) {
		t.Fatalf("stale replay err=%v", err)
	}
	// A pair matchable only under the new window.
	if _, err = rt.Ingest(command("r3", domain.Right, "r", 3, 1, 130)); err != nil {
		t.Fatal(err)
	}
	if batch, err = rt.Ingest(command("l3", domain.Left, "l", 3, 1, 145)); err != nil || len(batch.Events) != 1 {
		t.Fatalf("new-window match batch=%+v err=%v", batch, err)
	}
	// The freed right record seals only under the new window: 105+20=125, not 105+10=115.
	if batch, err = rt.ApplyFrontier(FrontierCommand{Action: "advance", Side: domain.Left, Source: "l", Partition: "p", Generation: 1, Position: 120}); err != nil || len(batch.Events) != 0 {
		t.Fatalf("frontier 120 batch=%+v err=%v", batch, err)
	}
	if batch, err = rt.ApplyFrontier(FrontierCommand{Action: "advance", Side: domain.Left, Source: "l", Partition: "p", Generation: 1, Position: 126}); err != nil || len(batch.Events) != 1 || batch.Events[0].Kind != domain.UnmatchedOutput {
		t.Fatalf("frontier 126 batch=%+v err=%v", batch, err)
	}
	wantOutputs := outputIDs(rt.Outputs())
	consumer := rt.OpenConsumer("sink")
	wantBatches, err := rt.Poll("sink", consumer.Generation, 0, 100)
	if err != nil || len(wantBatches) != 4 {
		t.Fatalf("batches=%+v err=%v", wantBatches, err)
	}
	// Reopen without a checkpoint: the WAL tail replays every frame, including
	// the window change, and must not republish anything.
	replayed, err := Open(config, clock)
	if err != nil {
		t.Fatal(err)
	}
	if status := replayed.Status(); status.Paused || status.Window != newWindow || status.WindowEffective != result.EffectiveOffset {
		t.Fatalf("replayed status %+v", status)
	}
	if got := outputIDs(replayed.Outputs()); !equalIDs(got, wantOutputs) {
		t.Fatalf("replayed outputs %v != %v", got, wantOutputs)
	}
	replayedConsumer := replayed.OpenConsumer("sink")
	gotBatches, err := replayed.Poll("sink", replayedConsumer.Generation, 0, 100)
	if err != nil || len(gotBatches) != len(wantBatches) {
		t.Fatalf("replayed batches=%+v err=%v", gotBatches, err)
	}
	// A checkpoint after the switch restores the same effective position.
	if _, err = replayed.Checkpoint(); err != nil {
		t.Fatal(err)
	}
	recovered, err := Open(config, clock)
	if err != nil {
		t.Fatal(err)
	}
	if status := recovered.Status(); status.Paused || status.Window != newWindow || status.WindowEffective != result.EffectiveOffset {
		t.Fatalf("recovered status %+v", status)
	}
	if got := outputIDs(recovered.Outputs()); !equalIDs(got, wantOutputs) {
		t.Fatalf("recovered outputs %v != %v", got, wantOutputs)
	}
}

func equalIDs(a, b []string) bool {
	if len(a) != len(b) {
		return false
	}
	for i := range a {
		if a[i] != b[i] {
			return false
		}
	}
	return true
}

func TestRuntimePauseStateReplaysFromWAL(t *testing.T) {
	dir := filepath.Join(t.TempDir(), "data")
	clock := func() time.Time { return time.Unix(0, 100) }
	config := Config{DataDir: dir, Contract: "test", Window: domain.Window{Before: 10, After: 10, LowerInclusive: true, UpperInclusive: true}}
	rt, err := Open(config, clock)
	if err != nil {
		t.Fatal(err)
	}
	if err = rt.Pause(); err != nil {
		t.Fatal(err)
	}
	reopened, err := Open(config, clock)
	if err != nil {
		t.Fatal(err)
	}
	if !reopened.Status().Paused {
		t.Fatal("pause did not survive reopen")
	}
	if _, err = reopened.Ingest(command("l1", domain.Left, "l", 1, 1, 100)); !errors.Is(err, ErrPublicationPaused) {
		t.Fatalf("ingest while paused err=%v", err)
	}
	if err = reopened.Resume(); err != nil {
		t.Fatal(err)
	}
	if _, err = reopened.Ingest(command("l1", domain.Left, "l", 1, 1, 100)); err != nil {
		t.Fatal(err)
	}
	if _, err = reopened.Checkpoint(); err != nil {
		t.Fatal(err)
	}
	recovered, err := Open(config, clock)
	if err != nil {
		t.Fatal(err)
	}
	if recovered.Status().Paused {
		t.Fatal("resume did not survive checkpoint")
	}
}
