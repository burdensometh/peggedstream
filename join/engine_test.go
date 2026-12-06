package join

import (
	"errors"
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

func TestWindowChangeRetractsAndRematchesInOneBatch(t *testing.T) {
	idx := temporal.NewIndex()
	f := frontier.NewTracker()
	e, err := New(domain.Window{Before: 2, After: 10, LowerInclusive: true, UpperInclusive: true}, "test", idx, f)
	if err != nil {
		t.Fatal(err)
	}
	if _, err = e.Apply(record(domain.Right, 1, 1, 105), 1); err != nil {
		t.Fatal(err)
	}
	if _, err = e.Apply(record(domain.Right, 2, 1, 97), 2); err != nil {
		t.Fatal(err)
	}
	out, err := e.Apply(record(domain.Left, 1, 1, 100), 3)
	if err != nil || len(out) != 1 || out[0].Kind != domain.MatchOutput {
		t.Fatalf("initial match %+v err=%v", out, err)
	}
	oldMatch := out[0].ID
	out, err = e.ChangeWindow(domain.Window{Before: 5, After: 4, LowerInclusive: true, UpperInclusive: true}, 4)
	if err != nil {
		t.Fatal(err)
	}
	if len(out) != 2 || out[0].Kind != domain.RetractOutput || out[0].Retracts != oldMatch || out[1].Kind != domain.MatchOutput {
		t.Fatalf("switch outputs %+v", out)
	}
	rematch := out[1]
	if rematch.Left == nil || rematch.Right == nil || rematch.Right.ID.Sequence != 2 {
		t.Fatalf("rematch %+v", rematch)
	}
	if len(e.activeOutputs) != 1 || e.activeOutputs[rematch.ID].ID != rematch.ID {
		t.Fatalf("active outputs %+v", e.activeOutputs)
	}
	freed := domain.Ref(record(domain.Right, 1, 1, 105)).String()
	if len(e.pending) != 1 {
		t.Fatalf("pending %+v", e.pending)
	}
	if _, ok := e.pending[freed]; !ok {
		t.Fatalf("freed record not pending %+v", e.pending)
	}
}

func TestWindowChangeRejectsSealedHistoryRematch(t *testing.T) {
	e, f := engine(t)
	if _, err := e.Apply(record(domain.Left, 1, 1, 100), 1); err != nil {
		t.Fatal(err)
	}
	if err := f.Register(domain.Right, "right", "p0", 1, 111); err != nil {
		t.Fatal(err)
	}
	if out := e.SealEligible(2); len(out) != 1 || out[0].Kind != domain.UnmatchedOutput {
		t.Fatalf("not sealed %+v", out)
	}
	if _, err := e.Apply(record(domain.Right, 1, 1, 115), 3); err != nil {
		t.Fatal(err)
	}
	wide := domain.Window{Before: 10, After: 20, LowerInclusive: true, UpperInclusive: true}
	if err := e.CheckWindow(wide); !errors.Is(err, ErrWindowHistoryUnavailable) {
		t.Fatalf("check err=%v", err)
	}
	if _, err := e.ChangeWindow(wide, 4); !errors.Is(err, ErrWindowHistoryUnavailable) {
		t.Fatalf("change err=%v", err)
	}
	if e.Window() != (domain.Window{Before: 10, After: 10, LowerInclusive: true, UpperInclusive: true}) {
		t.Fatalf("window moved after rejection %+v", e.Window())
	}
	if len(e.activeOutputs) != 1 || len(e.retractions) != 0 {
		t.Fatalf("state mutated after rejection %+v %+v", e.activeOutputs, e.retractions)
	}
	narrower := domain.Window{Before: 10, After: 12, LowerInclusive: true, UpperInclusive: true}
	out, err := e.ChangeWindow(narrower, 5)
	if err != nil {
		t.Fatal(err)
	}
	if len(out) != 0 {
		t.Fatalf("unexpected outputs %+v", out)
	}
	if e.Window() != narrower {
		t.Fatalf("window not applied %+v", e.Window())
	}
}

func TestWindowChangeResealsPendingUnderNarrowerWindow(t *testing.T) {
	e, f := engine(t)
	if _, err := e.Apply(record(domain.Left, 1, 1, 100), 1); err != nil {
		t.Fatal(err)
	}
	if err := f.Register(domain.Right, "right", "p0", 1, 105); err != nil {
		t.Fatal(err)
	}
	if out := e.SealEligible(2); len(out) != 0 {
		t.Fatalf("sealed early %+v", out)
	}
	out, err := e.ChangeWindow(domain.Window{Before: 10, After: 3, LowerInclusive: true, UpperInclusive: true}, 3)
	if err != nil {
		t.Fatal(err)
	}
	if len(out) != 1 || out[0].Kind != domain.UnmatchedOutput {
		t.Fatalf("not resealed %+v", out)
	}
	if len(e.pending) != 0 {
		t.Fatalf("still pending %+v", e.pending)
	}
}

func TestWindowChangeKeepsStableIdentityAcrossSwitches(t *testing.T) {
	e, _ := engine(t)
	if _, err := e.Apply(record(domain.Right, 1, 1, 105), 1); err != nil {
		t.Fatal(err)
	}
	out, err := e.Apply(record(domain.Left, 1, 1, 100), 2)
	if err != nil || len(out) != 1 {
		t.Fatalf("match %+v err=%v", out, err)
	}
	matchID := out[0].ID
	narrow := domain.Window{Before: 10, After: 4, LowerInclusive: true, UpperInclusive: true}
	wide := domain.Window{Before: 10, After: 10, LowerInclusive: true, UpperInclusive: true}
	first, err := e.ChangeWindow(narrow, 3)
	if err != nil || len(first) != 1 || first[0].Kind != domain.RetractOutput {
		t.Fatalf("first switch %+v err=%v", first, err)
	}
	back, err := e.ChangeWindow(wide, 4)
	if err != nil || len(back) != 1 || back[0].Kind != domain.MatchOutput || back[0].ID != matchID {
		t.Fatalf("rematch identity changed %+v err=%v", back, err)
	}
	second, err := e.ChangeWindow(narrow, 5)
	if err != nil || len(second) != 1 || second[0].Kind != domain.RetractOutput {
		t.Fatalf("second switch %+v err=%v", second, err)
	}
	if first[0].ID == second[0].ID {
		t.Fatalf("retraction identity reused across switches %s", first[0].ID)
	}
}

func TestWindowChangeSurvivesSnapshotRestore(t *testing.T) {
	e, f := engine(t)
	if _, err := e.Apply(record(domain.Right, 1, 1, 105), 1); err != nil {
		t.Fatal(err)
	}
	if _, err := e.Apply(record(domain.Left, 1, 1, 100), 2); err != nil {
		t.Fatal(err)
	}
	narrow := domain.Window{Before: 10, After: 4, LowerInclusive: true, UpperInclusive: true}
	if _, err := e.ChangeWindow(narrow, 3); err != nil {
		t.Fatal(err)
	}
	snapshot := e.Snapshot()
	restored, err := New(domain.Window{Before: 10, After: 10, LowerInclusive: true, UpperInclusive: true}, "test", temporal.NewIndex(), f)
	if err != nil {
		t.Fatal(err)
	}
	restored.Restore(snapshot)
	if restored.Window() != narrow {
		t.Fatalf("window not restored %+v", restored.Window())
	}
	if restored.windowSeq != e.windowSeq {
		t.Fatalf("window sequence not restored %d != %d", restored.windowSeq, e.windowSeq)
	}
	if len(restored.retractions) != 1 || len(restored.pending) != 2 {
		t.Fatalf("state not restored %+v %+v", restored.retractions, restored.pending)
	}
}
