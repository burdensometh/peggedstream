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
	e, err := New(domain.Window{Before: 10, After: 10, LowerInclusive: true, UpperInclusive: true}, "test", idx, f)
	if err != nil {
		t.Fatal(err)
	}
	return e, f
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
