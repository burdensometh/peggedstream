package join

import (
	"peggedstream/domain"
	"peggedstream/frontier"
	"peggedstream/temporal"
	"testing"
)

func record(side domain.Side, sequence, version uint64, event int64) domain.Record {
	return domain.Record{ID: domain.RecordID{Side: side, Source: string(side), Partition: "p0", Sequence: sequence}, Key: "k", EventTime: event, Version: version, Payload: map[string]string{"v": "x"}}
}
func engine(t *testing.T) (*Engine, *frontier.Tracker) {
	t.Helper()
	idx := temporal.NewIndex()
	f := frontier.NewTracker()
	e, err := New(domain.Window{Before: 10, After: 10, LowerInclusive: true, UpperInclusive: true}, domain.JoinModeWindowed, "test", idx, f)
	if err != nil {
		t.Fatal(err)
	}
	return e, f
}

func asOfEngine(t *testing.T, window domain.Window) (*Engine, *frontier.Tracker) {
	t.Helper()
	idx := temporal.NewIndex()
	f := frontier.NewTracker()
	e, err := New(window, domain.JoinModeAsOf, "test", idx, f)
	if err != nil {
		t.Fatal(err)
	}
	return e, f
}

func TestAsOfPicksOnlyNearestRightNotAfterLeft(t *testing.T) {
	e, _ := asOfEngine(t, domain.Window{Before: 1000, After: 0, LowerInclusive: true, UpperInclusive: true})
	must := func(record domain.Record, want int) []domain.Output {
		t.Helper()
		out, err := e.Apply(record, 1)
		if err != nil {
			t.Fatal(err)
		}
		if len(out) != want {
			t.Fatalf("record %s out=%+v", record.ID.String(), out)
		}
		return out
	}
	must(record(domain.Right, 1, 1, 90), 0)
	must(record(domain.Right, 2, 1, 95), 0)
	must(record(domain.Right, 3, 1, 108), 0) // later than the left below: never eligible
	out := must(record(domain.Left, 1, 1, 100), 1)
	if out[0].Kind != domain.MatchOutput || out[0].Right == nil || out[0].Right.ID.Sequence != 2 {
		t.Fatalf("expected nearest right sequence 2, got %+v", out[0])
	}
	if active := e.Outputs(); len(active) != 1 {
		t.Fatalf("windowed behaviour leaked extra matches: %+v", active)
	}
}

func TestAsOfRightAmendmentAndDeleteRekeySelection(t *testing.T) {
	e, _ := asOfEngine(t, domain.Window{Before: 1000, After: 1000, LowerInclusive: true, UpperInclusive: true})
	mustApply(t, e, record(domain.Right, 1, 1, 80), 0)
	mustApply(t, e, record(domain.Right, 2, 1, 95), 0)
	out := mustApply(t, e, record(domain.Left, 1, 1, 100), 1)
	if out[0].Right.ID.Sequence != 2 {
		t.Fatalf("expected right 2 first %+v", out[0])
	}
	oldID := out[0].ID
	// Amend right 2 (still nearest at event 95): the superseded version's match
	// is retracted, then the new version is matched afresh.
	amended := record(domain.Right, 2, 2, 95)
	out = mustApply(t, e, amended, 2)
	if len(out) != 2 || out[0].Kind != domain.RetractOutput || out[0].Retracts != oldID || out[1].Kind != domain.MatchOutput {
		t.Fatalf("amendment did not revoke and replace: %+v", out)
	}
	if out[1].Right.ID.Sequence != 2 {
		t.Fatalf("amended version should stay selected %+v", out[1])
	}
	// Delete right 2 entirely; its superseded match is retracted and selection
	// must fall back to right 1.
	deleted := record(domain.Right, 2, 3, 95)
	deleted.Deleted = true
	out = mustApply(t, e, deleted, 2)
	if len(out) != 2 || out[0].Kind != domain.RetractOutput || out[1].Kind != domain.MatchOutput || out[1].Right.ID.Sequence != 1 {
		t.Fatalf("delete did not fall back to older right: %+v", out)
	}
}

func TestAsOfTieBreaksByVersionThenIdentity(t *testing.T) {
	e, _ := asOfEngine(t, domain.Window{Before: 1000, After: 1000, LowerInclusive: true, UpperInclusive: true})
	// Two distinct rights at the same event time; identity decides.
	for seq := uint64(1); seq <= 2; seq++ {
		mustApply(t, e, record(domain.Right, seq, 1, 100), 0)
	}
	out := mustApply(t, e, record(domain.Left, 1, 1, 100), 1)
	if out[0].Right.ID.Sequence != 2 {
		t.Fatalf("expected greatest identity to win the tie, got %+v", out[0])
	}
}

func TestAsOfUnmatchedStillSealedByFrontier(t *testing.T) {
	e, f := asOfEngine(t, domain.Window{Before: 10, After: 10, LowerInclusive: true, UpperInclusive: true})
	_ = f.Register(domain.Right, "right", "p0", 1, 109)
	mustApply(t, e, record(domain.Left, 1, 1, 100), 0)
	if out := e.SealEligible(2); len(out) != 0 {
		t.Fatalf("sealed early %+v", out)
	}
	if _, ok := f.Global(domain.Right, 2); !ok {
		t.Fatal("right frontier was not registered")
	}
	_ = f.Advance(domain.Right, "right", "p0", 1, 111)
	out := e.SealEligible(3)
	if len(out) != 1 || out[0].Kind != domain.UnmatchedOutput {
		t.Fatalf("unmatched not sealed %+v", out)
	}
}

func TestAsOfLeftDeleteFreesSelectedRight(t *testing.T) {
	e, f := asOfEngine(t, domain.Window{Before: 10, After: 10, LowerInclusive: true, UpperInclusive: true})
	mustApply(t, e, record(domain.Right, 1, 1, 95), 0)
	mustApply(t, e, record(domain.Left, 1, 1, 100), 1)
	_ = f.Register(domain.Left, "left", "p0", 1, 100)
	_ = f.Register(domain.Right, "right", "p0", 1, 95)
	if out := e.SealEligible(2); len(out) != 0 {
		t.Fatalf("selected pair sealed early: %+v", out)
	}
	// Deleting the selecting left retracts the match and, because no other
	// left selects right 1, leaves the right pending for its own frontier seal.
	deleted := record(domain.Left, 1, 2, 100)
	deleted.Deleted = true
	mustApply(t, e, deleted, 1)
	for _, out := range e.Outputs() {
		if out.Kind == domain.MatchOutput {
			t.Fatalf("left delete left an active match: %+v", out)
		}
	}
}

func TestAsOfRightOrphanSealedByLeftFrontier(t *testing.T) {
	e, f := asOfEngine(t, domain.Window{Before: 10, After: 10, LowerInclusive: true, UpperInclusive: true})
	mustApply(t, e, record(domain.Right, 1, 1, 100), 0)
	_ = f.Register(domain.Left, "left", "p0", 1, 109)
	if out := e.SealEligible(1); len(out) != 0 {
		t.Fatalf("sealed early %+v", out)
	}
	_ = f.Advance(domain.Left, "left", "p0", 1, 111)
	out := e.SealEligible(2)
	if len(out) != 1 || out[0].Kind != domain.UnmatchedOutput || out[0].Right == nil {
		t.Fatalf("right orphan not sealed %+v", out)
	}
}

func TestAsOfDisplacedRightBecomesSealable(t *testing.T) {
	e, f := asOfEngine(t, domain.Window{Before: 10, After: 10, LowerInclusive: true, UpperInclusive: true})
	mustApply(t, e, record(domain.Right, 1, 1, 95), 0)
	mustApply(t, e, record(domain.Left, 1, 1, 100), 1)
	// A nearer right arrives, displacing right 1. The left selection moves and
	// the displaced right must become eligible for its own unmatched seal.
	shouldMatch := mustApply(t, e, record(domain.Right, 2, 1, 99), 2)
	if len(shouldMatch) != 2 || shouldMatch[0].Kind != domain.RetractOutput || shouldMatch[1].Right.ID.Sequence != 2 {
		t.Fatalf("displacement did not retract and reselect: %+v", shouldMatch)
	}
	_ = f.Register(domain.Left, "left", "p0", 1, 100)
	_ = f.Register(domain.Right, "right", "p0", 1, 99)
	if out := e.SealEligible(1); len(out) != 0 {
		t.Fatalf("sealed before frontier moved: %+v", out)
	}
	_ = f.Advance(domain.Left, "left", "p0", 1, 111)
	out := e.SealEligible(2)
	if len(out) != 1 || out[0].Kind != domain.UnmatchedOutput || out[0].Right.ID.Sequence != 1 {
		t.Fatalf("displaced right not sealed unmatched: %+v", out)
	}
}

func mustApply(t *testing.T, e *Engine, rec domain.Record, want int) []domain.Output {
	t.Helper()
	out, err := e.Apply(rec, 1)
	if err != nil {
		t.Fatal(err)
	}
	if len(out) != want {
		t.Fatalf("record %s out=%+v", rec.ID.String(), out)
	}
	return out
}

func TestMatchThenAmendRetractsOnlyAffectedOutput(t *testing.T) {
	e, _ := engine(t)
	if out, err := e.Apply(record(domain.Right, 1, 1, 105), 1); err != nil || len(out) != 0 {
		t.Fatalf("right out=%+v err=%v", out, err)
	}
	out, err := e.Apply(record(domain.Left, 1, 1, 100), 2)
	if err != nil || len(out) != 1 || out[0].Kind != domain.MatchOutput {
		t.Fatalf("match %+v err=%v", out, err)
	}
	oldID := out[0].ID
	amended := record(domain.Left, 1, 2, 100)
	amended.Payload = map[string]string{"v": "new"}
	out, err = e.Apply(amended, 3)
	if err != nil {
		t.Fatal(err)
	}
	if len(out) != 2 || out[0].Kind != domain.RetractOutput || out[0].Retracts != oldID || out[1].Kind != domain.MatchOutput {
		t.Fatalf("unexpected correction %+v", out)
	}
	if out[1].ID == oldID {
		t.Fatal("versioned output identity did not change")
	}
}

func TestOuterSealWaitsForOppositeFrontier(t *testing.T) {
	e, f := engine(t)
	_, _ = e.Apply(record(domain.Left, 1, 1, 100), 1)
	_ = f.Register(domain.Right, "right", "p0", 1, 109)
	if out := e.SealEligible(2); len(out) != 0 {
		t.Fatalf("sealed early %+v", out)
	}
	_ = f.Advance(domain.Right, "right", "p0", 1, 111)
	out := e.SealEligible(3)
	if len(out) != 1 || out[0].Kind != domain.UnmatchedOutput {
		t.Fatalf("not sealed %+v", out)
	}
}
