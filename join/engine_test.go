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

func keyedRecord(side domain.Side, sequence, version uint64, event int64, key string) domain.Record {
	r := record(side, sequence, version, event)
	r.Key = key
	return r
}

func matchesIn(outputs []domain.Output, kind domain.OutputKind) []domain.Output {
	var out []domain.Output
	for _, value := range outputs {
		if value.Kind == kind {
			out = append(out, value)
		}
	}
	return out
}

func (e *Engine) activeFor(ref string) []domain.Output {
	e.mu.Lock()
	defer e.mu.Unlock()
	var out []domain.Output
	for id := range e.byRecord[ref] {
		if output, ok := e.activeOutputs[id]; ok {
			out = append(out, output)
		}
	}
	return out
}

// A re-key must retract every active match produced under the old key and
// produce the matches the new key justifies, all in one batch.
func TestRekeyWithdrawsOldMatchesAndProducesNewOnes(t *testing.T) {
	e, _ := engine(t)
	oldPeer := keyedRecord(domain.Right, 1, 1, 105, "old")
	newPeer := keyedRecord(domain.Right, 2, 1, 104, "new")
	if _, err := e.Apply(oldPeer, 1); err != nil {
		t.Fatal(err)
	}
	if _, err := e.Apply(newPeer, 2); err != nil {
		t.Fatal(err)
	}
	left := keyedRecord(domain.Left, 1, 1, 100, "old")
	out, err := e.Apply(left, 3)
	if err != nil || len(matchesIn(out, domain.MatchOutput)) != 1 {
		t.Fatalf("initial match %+v err=%v", out, err)
	}
	oldMatchID := matchesIn(out, domain.MatchOutput)[0].ID

	rekeyed := keyedRecord(domain.Left, 1, 2, 100, "new")
	rekeyed.Payload = map[string]string{"v": "new"}
	out, err = e.Apply(rekeyed, 4)
	if err != nil {
		t.Fatal(err)
	}
	// The batch order is retractions before replacements.
	if len(out) != 2 || out[0].Kind != domain.RetractOutput || out[0].Retracts != oldMatchID || out[1].Kind != domain.MatchOutput {
		t.Fatalf("unexpected rekey batch %+v", out)
	}
	newMatch := out[1]
	if newMatch.Left == nil || newMatch.Left.ID != rekeyed.ID || newMatch.Left.Version != 2 {
		t.Fatalf("new-key match not anchored on the re-keyed identity: %+v", newMatch)
	}
	if newMatch.Right == nil || newMatch.Right.ID != newPeer.ID {
		t.Fatalf("new-key match paired the wrong peer: %+v", newMatch)
	}
	// The old-key match must be gone and the old peer must not remain matched.
	if active := e.activeFor(domain.Ref(oldPeer).String()); len(active) != 0 {
		t.Fatalf("old-key peer still matched: %+v", active)
	}
}

// When both keys have no partner, each side is decided by its own frontier.
func TestRekeyBothKeysUnmatchedSealIndependently(t *testing.T) {
	e, f := engine(t)
	oldPeer := keyedRecord(domain.Right, 1, 1, 105, "old")
	if _, err := e.Apply(oldPeer, 1); err != nil {
		t.Fatal(err)
	}
	left := keyedRecord(domain.Left, 1, 1, 100, "old")
	out, err := e.Apply(left, 2)
	if err != nil || len(matchesIn(out, domain.MatchOutput)) != 1 {
		t.Fatalf("initial match %+v err=%v", out, err)
	}
	// Re-key to a key with no opposite records at all.
	rekeyed := keyedRecord(domain.Left, 1, 2, 100, "isolated")
	out, err = e.Apply(rekeyed, 3)
	if err != nil || len(out) != 1 || out[0].Kind != domain.RetractOutput {
		t.Fatalf("rekey retraction %+v err=%v", out, err)
	}
	if active := e.activeFor(domain.Ref(oldPeer).String()); len(active) != 0 {
		t.Fatalf("old counterpart should be unmatched again: %+v", active)
	}
	// Old peer is still pending on the right; the re-keyed left record is
	// pending on the left. Each seals under the opposite frontier.
	if out := e.SealEligible(4); len(out) != 0 {
		t.Fatalf("sealed before any frontier: %+v", out)
	}
	_ = f.Register(domain.Left, "left", "p0", 1, 120)
	_ = f.Register(domain.Right, "right", "p0", 1, 120)
	out = e.SealEligible(5)
	var leftUnmatched, rightUnmatched int
	for _, value := range out {
		if value.Kind != domain.UnmatchedOutput {
			continue
		}
		if value.Left != nil && value.Left.ID == rekeyed.ID {
			leftUnmatched++
		}
		if value.Right != nil && value.Right.ID == oldPeer.ID {
			rightUnmatched++
		}
	}
	if leftUnmatched != 1 || rightUnmatched != 1 {
		t.Fatalf("unmatched seal did not cover both keys: %+v", out)
	}
}

// Other records sharing the old key must not be touched by one record's re-key.
func TestRekeyLeavesOtherOldKeyInputsIntact(t *testing.T) {
	e, _ := engine(t)
	peer := keyedRecord(domain.Right, 1, 1, 105, "old")
	if _, err := e.Apply(peer, 1); err != nil {
		t.Fatal(err)
	}
	moving := keyedRecord(domain.Left, 1, 1, 100, "old")
	if _, err := e.Apply(moving, 2); err != nil {
		t.Fatal(err)
	}
	sibling := keyedRecord(domain.Left, 2, 1, 101, "old")
	out, err := e.Apply(sibling, 3)
	if err != nil || len(matchesIn(out, domain.MatchOutput)) != 1 {
		t.Fatalf("sibling match %+v err=%v", out, err)
	}
	siblingMatchID := matchesIn(out, domain.MatchOutput)[0].ID
	rekeyed := keyedRecord(domain.Left, 1, 2, 100, "new")
	out, err = e.Apply(rekeyed, 4)
	if err != nil {
		t.Fatal(err)
	}
	for _, value := range out {
		if value.Kind == domain.RetractOutput && value.Retracts == siblingMatchID {
			t.Fatalf("sibling old-key match was wrongly retracted: %+v", value)
		}
	}
	if active := e.activeFor(domain.Ref(sibling).String()); len(active) != 1 || active[0].ID != siblingMatchID {
		t.Fatalf("sibling match lost: %+v", active)
	}
}

// A counterpart previously sealed unmatched must be withdrawn when a later
// match arrives, in the same batch as the replacement match.
func TestLateMatchRetractsSealedUnmatched(t *testing.T) {
	e, f := engine(t)
	orphan := keyedRecord(domain.Left, 1, 1, 100, "k")
	if _, err := e.Apply(orphan, 1); err != nil {
		t.Fatal(err)
	}
	_ = f.Register(domain.Right, "right", "p0", 1, 111)
	sealed := e.SealEligible(2)
	if len(sealed) != 1 || sealed[0].Kind != domain.UnmatchedOutput {
		t.Fatalf("expected sealed unmatched %+v", sealed)
	}
	sealedID := sealed[0].ID
	peer := keyedRecord(domain.Right, 1, 1, 105, "k")
	out, err := e.Apply(peer, 3)
	if err != nil || len(out) != 2 {
		t.Fatalf("late match %+v err=%v", out, err)
	}
	if out[0].Kind != domain.RetractOutput || out[0].Retracts != sealedID {
		t.Fatalf("sealed unmatched not retracted first: %+v", out)
	}
	if out[1].Kind != domain.MatchOutput {
		t.Fatalf("replacement match missing: %+v", out)
	}
}
