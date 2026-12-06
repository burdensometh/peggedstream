package runtime_test

import (
	"os"
	"path/filepath"
	"testing"
	"time"

	"peggedstream/domain"
	"peggedstream/join"
	"peggedstream/runtime"
)

type nanoClock struct{ now int64 }

func (c *nanoClock) Clock() runtime.Clock {
	return func() time.Time { return time.Unix(0, c.now) }
}

func graceConfig(t *testing.T, grace int64) (runtime.Config, *nanoClock) {
	t.Helper()
	clock := &nanoClock{now: 100}
	cfg := runtime.Config{
		DataDir:  filepath.Join(t.TempDir(), "data"),
		Contract: "grace-runtime",
		Window:   domain.Window{Before: 10, After: 10, LowerInclusive: true, UpperInclusive: true},
		Grace:    grace,
	}
	return cfg, clock
}

func graceCommand(req string, side domain.Side, source string, sequence, version uint64, eventTime int64) domain.Command {
	return domain.Command{
		RequestID: req, Kind: domain.Upsert,
		ID:  domain.RecordID{Side: side, Source: source, Partition: "p", Sequence: sequence},
		Key: "k", EventTime: eventTime, Version: version,
	}
}

func graceFrontier(action string, side domain.Side, source string, generation uint64, position int64) runtime.FrontierCommand {
	return runtime.FrontierCommand{Action: action, Side: side, Source: source, Partition: "p", Generation: generation, Position: position}
}

func outputKindCounts(outputs []domain.Output) (matches, unmatched, retracts int) {
	for _, out := range outputs {
		switch out.Kind {
		case domain.MatchOutput:
			matches++
		case domain.UnmatchedOutput:
			unmatched++
		case domain.RetractOutput:
			retracts++
		}
	}
	return
}

func findRuntimeOutput(outputs []domain.Output, id string) (domain.Output, bool) {
	for _, out := range outputs {
		if out.ID == id {
			return out, true
		}
	}
	return domain.Output{}, false
}

// sealLeft drives the standard left=100 / right-window boundary and returns
// the published unmatched. Caller controls the clock via clock.now.
func sealLeft(t *testing.T, rt *runtime.Runtime, clock *nanoClock, grace int64) domain.Output {
	t.Helper()
	if _, err := rt.Ingest(graceCommand("l1", domain.Left, "l", 1, 1, 100)); err != nil {
		t.Fatal(err)
	}
	clock.now = 100
	if _, err := rt.ApplyFrontier(graceFrontier("register", domain.Right, "r", 1, 109)); err != nil {
		t.Fatal(err)
	}
	clock.now = 200
	batch, err := rt.ApplyFrontier(graceFrontier("advance", domain.Right, "r", 1, 111))
	if err != nil {
		t.Fatal(err)
	}
	if len(batch.Events) != 1 || batch.Events[0].Kind != domain.UnmatchedOutput {
		t.Fatalf("seal batch=%+v err=%v", batch, err)
	}
	u := batch.Events[0]
	if u.GraceDeadline != 200+grace {
		t.Fatalf("deadline=%d want %d", u.GraceDeadline, 200+grace)
	}
	return u
}

func TestRuntimeGraceRevokesUnmatchedInSameBatchAndDuplicateIsNoop(t *testing.T) {
	cfg, clock := graceConfig(t, 1000)
	rt, err := runtime.Open(cfg, clock.Clock())
	if err != nil {
		t.Fatal(err)
	}
	u := sealLeft(t, rt, clock, 1000)

	clock.now = 500 // deadline is 1200
	late := graceCommand("r1", domain.Right, "r", 1, 1, 108)
	batch, err := rt.Ingest(late)
	if err != nil {
		t.Fatal(err)
	}
	if batch.ID != 2 || len(batch.Events) != 2 {
		t.Fatalf("late batch must be one new batch with retraction+match: %+v", batch)
	}
	if batch.Events[0].Kind != domain.RetractOutput || batch.Events[0].Retracts != u.ID || batch.Events[0].Cause != join.CauseLateGraceRevoke {
		t.Fatalf("batch[0] must retract %s: %+v", u.ID, batch.Events[0])
	}
	if batch.Events[1].Kind != domain.MatchOutput {
		t.Fatalf("batch[1] must be the real match: %+v", batch.Events[1])
	}
	if batch.Events[1].Left == nil || batch.Events[1].Right == nil ||
		batch.Events[1].Left.ID.Sequence != 1 || batch.Events[1].Right.ID.Sequence != 1 {
		t.Fatalf("match refs wrong: %+v", batch.Events[1])
	}

	matches, unmatched, retracts := outputKindCounts(rt.Outputs())
	if matches != 1 || unmatched != 0 || retracts != 1 {
		t.Fatalf("output counts after grace revoke: match=%d unmatched=%d retract=%d", matches, unmatched, retracts)
	}
	for _, out := range rt.Outputs() {
		if out.ID == u.ID {
			t.Fatal("published unmatched must no longer be an active output")
		}
	}
	if rej := rt.Rejections(); len(rej) != 0 {
		t.Fatalf("within-grace arrival produced rejections: %+v", rej)
	}

	// Identical retry (same request id + digest) must have no second effect.
	dup, err := rt.Ingest(late)
	if err != nil {
		t.Fatal(err)
	}
	if dup.ID != 0 || len(dup.Events) != 0 {
		t.Fatalf("duplicate late arrival must return an empty batch: %+v", dup)
	}
	matches, unmatched, retracts = outputKindCounts(rt.Outputs())
	if matches != 1 || unmatched != 0 || retracts != 1 {
		t.Fatalf("duplicate changed output counts: %d/%d/%d", matches, unmatched, retracts)
	}

	// Frontier advances far past every boundary: matched inputs stay matched.
	clock.now = 600
	if _, err := rt.ApplyFrontier(graceFrontier("register", domain.Left, "l", 1, 0)); err != nil {
		t.Fatal(err)
	}
	if _, err := rt.ApplyFrontier(graceFrontier("advance", domain.Right, "r", 1, 9999)); err != nil {
		t.Fatal(err)
	}
	if _, err := rt.ApplyFrontier(graceFrontier("advance", domain.Left, "l", 1, 9999)); err != nil {
		t.Fatal(err)
	}
	matches, unmatched, retracts = outputKindCounts(rt.Outputs())
	if matches != 1 || unmatched != 0 || retracts != 1 {
		t.Fatalf("frontier advance re-sealed matched input: %d/%d/%d outputs=%+v", matches, unmatched, retracts, rt.Outputs())
	}
}

func TestRuntimeGraceCheckpointReopenKeepsOriginalDeadlineAndEffects(t *testing.T) {
	cfg, clock := graceConfig(t, 1000)
	rt, err := runtime.Open(cfg, clock.Clock())
	if err != nil {
		t.Fatal(err)
	}
	u := sealLeft(t, rt, clock, 1000)
	clock.now = 500
	late := graceCommand("r1", domain.Right, "r", 1, 1, 108)
	if _, err := rt.Ingest(late); err != nil {
		t.Fatal(err)
	}
	if _, err := rt.Checkpoint(); err != nil {
		t.Fatal(err)
	}

	// Reopen at a clock inside the original deadline (1200): state is restored,
	// no replay tail exists.
	clock.now = 600
	reopened, err := runtime.Open(cfg, clock.Clock())
	if err != nil {
		t.Fatal(err)
	}
	matches, unmatched, retracts := outputKindCounts(reopened.Outputs())
	if matches != 1 || unmatched != 0 || retracts != 1 {
		t.Fatalf("recovered counts wrong: %d/%d/%d", matches, unmatched, retracts)
	}
	consumer := reopened.OpenConsumer("sink")
	batches, err := reopened.Poll("sink", consumer.Generation, 0, 100)
	if err != nil {
		t.Fatal(err)
	}
	if len(batches) != 2 {
		t.Fatalf("consumer should see seal batch and revocation batch, got %d: %+v", len(batches), batches)
	}
	if batches[0].Events[0].ID != u.ID || batches[1].Events[0].Retracts != u.ID {
		t.Fatalf("recovered batch order/identity wrong: %+v", batches)
	}
	if len(reopened.Rejections()) != 0 {
		t.Fatal("unexpected rejections after recovery")
	}

	// The recovered revocation is durable: repeating the same late command
	// through the restored gate stays a no-op and counts do not move.
	if dup, err := reopened.Ingest(late); err != nil || dup.ID != 0 {
		t.Fatalf("duplicate after checkpoint reopen must be empty no-op: batch=%+v err=%v", dup, err)
	}
	matches, unmatched, retracts = outputKindCounts(reopened.Outputs())
	if matches != 1 || unmatched != 0 || retracts != 1 {
		t.Fatalf("post-recovery duplicate changed counts: %d/%d/%d", matches, unmatched, retracts)
	}
}

// TestRuntimeGraceRestartPastOriginalDeadlineRejects is the precise
// restart-deadline clause: the deadline stored on the sealed unmatched is the
// original seal instant plus grace; reopening at a later clock must not
// recompute or extend it, so the late peer is still refused.
func TestRuntimeGraceRestartPastOriginalDeadlineRejects(t *testing.T) {
	cfg, clock := graceConfig(t, 1000)
	rt, err := runtime.Open(cfg, clock.Clock())
	if err != nil {
		t.Fatal(err)
	}
	u := sealLeft(t, rt, clock, 1000) // sealed at 200 -> deadline 1200
	if _, err := rt.Checkpoint(); err != nil {
		t.Fatal(err)
	}

	// Restart well past the original deadline. A naive implementation that
	// recomputed the deadline from the reopen instant would accept here.
	clock.now = 1300
	reopened, err := runtime.Open(cfg, clock.Clock())
	if err != nil {
		t.Fatal(err)
	}
	batch, err := reopened.Ingest(graceCommand("r1", domain.Right, "r", 1, 1, 108))
	if err != nil {
		t.Fatal(err)
	}
	if len(batch.Events) != 0 {
		t.Fatalf("late peer after persisted deadline must be withheld: %+v", batch.Events)
	}
	rej := reopened.Rejections()
	if len(rej) != 1 || rej[0].Reason != domain.ReasonGraceExpired ||
		rej[0].SealedOutput != u.ID || rej[0].Deadline != 1200 || rej[0].At != 1300 {
		t.Fatalf("rejection must carry the original deadline 1200: %+v", rej)
	}
	if active, ok := findRuntimeOutput(reopened.Outputs(), u.ID); !ok || active.Kind != domain.UnmatchedOutput || active.GraceDeadline != 1200 {
		t.Fatalf("sealed conclusion must survive restart unchanged: %+v ok=%v", active, ok)
	}
}

func TestRuntimeGraceExpiredRecordsQueryableRejectionAndReplayIsIdempotent(t *testing.T) {
	cfg, clock := graceConfig(t, 500)
	rt, err := runtime.Open(cfg, clock.Clock())
	if err != nil {
		t.Fatal(err)
	}
	u := sealLeft(t, rt, clock, 500) // deadline 700

	clock.now = 800
	late := graceCommand("r1", domain.Right, "r", 1, 1, 108)
	batch, err := rt.Ingest(late)
	if err != nil {
		t.Fatal(err)
	}
	if len(batch.Events) != 0 {
		t.Fatalf("expired arrival emitted outputs: %+v", batch.Events)
	}
	rej := rt.Rejections()
	if len(rej) != 1 {
		t.Fatalf("expected one rejection: %+v", rej)
	}
	firstID := rej[0].ID
	if rej[0].Reason != domain.ReasonGraceExpired || rej[0].SealedOutput != u.ID || rej[0].Deadline != 700 || rej[0].At != 800 {
		t.Fatalf("rejection content wrong: %+v", rej[0])
	}
	if _, ok := findRuntimeOutput(rt.Outputs(), u.ID); !ok {
		t.Fatal("sealed unmatched missing after expiry")
	}
	// Duplicate late command: no second rejection.
	if _, err := rt.Ingest(late); err != nil {
		t.Fatal(err)
	}
	if got := rt.Rejections(); len(got) != 1 || got[0].ID != firstID {
		t.Fatalf("duplicate produced second rejection: %+v", got)
	}

	// Checkpoint restart preserves the deadline and the rejection record.
	if _, err := rt.Checkpoint(); err != nil {
		t.Fatal(err)
	}
	checkpointed, err := runtime.Open(cfg, clock.Clock())
	if err != nil {
		t.Fatal(err)
	}
	if got := checkpointed.Rejections(); len(got) != 1 || got[0].ID != firstID {
		t.Fatalf("checkpoint recovery lost/duplicated rejection: %+v", got)
	}
	if _, ok := findRuntimeOutput(checkpointed.Outputs(), u.ID); !ok {
		t.Fatal("sealed unmatched not restored")
	}
	// A duplicate through the restored gate is still a no-op.
	if dup, err := checkpointed.Ingest(late); err != nil || dup.ID != 0 {
		t.Fatalf("restored duplicate must be empty no-op, batch=%+v err=%v", dup, err)
	}

	// Remove the checkpoint and replay the whole WAL from offset zero: the
	// deterministic reconstruction must yield exactly the same single
	// rejection and output set, with no duplicated effects.
	if err := os.Remove(filepath.Join(cfg.DataDir, "checkpoint.json")); err != nil {
		t.Fatal(err)
	}
	replayed, err := runtime.Open(cfg, clock.Clock())
	if err != nil {
		t.Fatal(err)
	}
	got := replayed.Rejections()
	if len(got) != 1 || got[0].ID != firstID {
		t.Fatalf("WAL replay did not reconstruct one identical rejection: %+v", got)
	}
	matches, unmatched, retracts := outputKindCounts(replayed.Outputs())
	if matches != 0 || unmatched != 1 || retracts != 0 {
		t.Fatalf("replayed output counts wrong: %d/%d/%d", matches, unmatched, retracts)
	}
	consumer := replayed.OpenConsumer("sink")
	batches, err := replayed.Poll("sink", consumer.Generation, 0, 100)
	if err != nil {
		t.Fatal(err)
	}
	if len(batches) != 1 || len(batches[0].Events) != 1 || batches[0].Events[0].ID != u.ID {
		t.Fatalf("replay must not append duplicate outbox batches: %+v", batches)
	}
}

func TestRuntimeGraceAcceptsLatePeerAfterRestartWithinOriginalDeadline(t *testing.T) {
	cfg, clock := graceConfig(t, 1000)
	rt, err := runtime.Open(cfg, clock.Clock())
	if err != nil {
		t.Fatal(err)
	}
	u := sealLeft(t, rt, clock, 1000) // sealed at 200 -> deadline 1200
	if _, err := rt.Checkpoint(); err != nil {
		t.Fatal(err)
	}

	// Restart at 300 and deliver the late peer then: the persisted deadline
	// (1200), not the restart instant, decides acceptance.
	clock.now = 300
	reopened, err := runtime.Open(cfg, clock.Clock())
	if err != nil {
		t.Fatal(err)
	}
	batch, err := reopened.Ingest(graceCommand("r1", domain.Right, "r", 1, 1, 108))
	if err != nil {
		t.Fatal(err)
	}
	if len(batch.Events) != 2 || batch.Events[0].Kind != domain.RetractOutput || batch.Events[0].Retracts != u.ID || batch.Events[1].Kind != domain.MatchOutput {
		t.Fatalf("post-restart within-deadline grace revocation failed: %+v", batch.Events)
	}
	if len(reopened.Rejections()) != 0 {
		t.Fatalf("accepted late peer recorded rejection: %+v", reopened.Rejections())
	}
}

func TestRuntimeGraceWALReplayWithinWindowHasNoSecondEffect(t *testing.T) {
	cfg, clock := graceConfig(t, 1000)
	rt, err := runtime.Open(cfg, clock.Clock())
	if err != nil {
		t.Fatal(err)
	}
	u := sealLeft(t, rt, clock, 1000)
	clock.now = 500
	late := graceCommand("r1", domain.Right, "r", 1, 1, 108)
	if _, err := rt.Ingest(late); err != nil {
		t.Fatal(err)
	}
	pre := rt.OpenConsumer("pre")
	preBatches, err := rt.Poll("pre", pre.Generation, 0, 100)
	if err != nil {
		t.Fatal(err)
	}
	if len(preBatches) != 2 {
		t.Fatalf("expected two outbox batches before restart, got %d: %+v", len(preBatches), preBatches)
	}

	// No checkpoint: full WAL replay rebuilds engine state and reconciles the
	// durable outbox; no second retraction/match batch may be appended.
	reopened, err := runtime.Open(cfg, clock.Clock())
	if err != nil {
		t.Fatal(err)
	}
	matches, unmatched, retracts := outputKindCounts(reopened.Outputs())
	if matches != 1 || unmatched != 0 || retracts != 1 {
		t.Fatalf("replayed within-grace counts wrong: %d/%d/%d", matches, unmatched, retracts)
	}
	if len(reopened.Rejections()) != 0 {
		t.Fatalf("replay produced rejections: %+v", reopened.Rejections())
	}
	consumer := reopened.OpenConsumer("sink")
	batches, err := reopened.Poll("sink", consumer.Generation, 0, 100)
	if err != nil {
		t.Fatal(err)
	}
	if len(batches) != 2 || len(batches[1].Events) != 2 || batches[1].Events[0].Retracts != u.ID {
		t.Fatalf("poll after replay wrong: %+v", batches)
	}
}
