package ingest_test

import (
	"errors"
	"testing"

	"peggedstream/domain"
	"peggedstream/ingest"
)

func ps14GatePair(request string, lSeq, rSeq uint64, lVer, rVer uint64) domain.PairCommand {
	return domain.PairCommand{
		RequestID: request,
		Left: domain.Command{
			Kind: domain.Upsert,
			ID:   domain.RecordID{Side: domain.Left, Source: "orders", Partition: "p0", Sequence: lSeq},
			Key:  "acct-7", EventTime: 100, Version: lVer,
			Payload: map[string]string{"order": request + "-l"},
		},
		Right: domain.Command{
			Kind: domain.Upsert,
			ID:   domain.RecordID{Side: domain.Right, Source: "payments", Partition: "p0", Sequence: rSeq},
			Key:  "acct-7", EventTime: 108, Version: rVer,
			Payload: map[string]string{"payment": request + "-r"},
		},
	}
}

func TestPS14GateDecidePairAcceptsBothIndependentPartitions(t *testing.T) {
	g := ingest.NewGate()
	pair := ps14GatePair("pair-1", 1, 1, 1, 1)
	decision, err := g.DecidePair(pair)
	if err != nil {
		t.Fatalf("DecidePair: %v", err)
	}
	if decision.Duplicate || decision.Digest != pair.Digest() {
		t.Fatalf("unexpected decision %+v", decision)
	}
	snap := g.Snapshot()
	if snap.Requests["pair-1"] != pair.Digest() {
		t.Fatalf("pair request not bound to digest: %+v", snap.Requests)
	}
	if snap.LastSequence["left/orders/p0"] != 1 || snap.LastSequence["right/payments/p0"] != 1 {
		t.Fatalf("partition sequences not advanced jointly: %+v", snap.LastSequence)
	}
	leftKey := pair.Left.ID.String()
	rightKey := pair.Right.ID.String()
	if snap.Versions[leftKey] != 1 || snap.Versions[rightKey] != 1 {
		t.Fatalf("record versions not recorded jointly: %+v", snap.Versions)
	}
	// Exact retry is a duplicate and changes nothing.
	retry, err := g.DecidePair(pair)
	if err != nil || !retry.Duplicate {
		t.Fatalf("retry decision=%+v err=%v", retry, err)
	}
	if got := g.Snapshot(); len(got.Requests) != 1 || len(got.LastSequence) != 2 || len(got.Versions) != 2 {
		t.Fatalf("duplicate retry mutated gate: %+v", got)
	}
}

func TestPS14GateDecidePairAtomicOnRightSequenceGap(t *testing.T) {
	g := ingest.NewGate()
	bad := ps14GatePair("pair-bad", 1, 9, 1, 1)
	_, err := g.DecidePair(bad)
	if !errors.Is(err, ingest.ErrSequenceGap) {
		t.Fatalf("expected ErrSequenceGap, got %v", err)
	}
	snap := g.Snapshot()
	if len(snap.Requests) != 0 || len(snap.LastSequence) != 0 || len(snap.Versions) != 0 {
		t.Fatalf("failed pair mutated gate: %+v", snap)
	}
	// The same two facts now validate with the right sequence corrected.
	good := ps14GatePair("pair-good", 1, 1, 1, 1)
	if _, err = g.DecidePair(good); err != nil {
		t.Fatalf("corrected pair rejected after atomic failure: %v", err)
	}
}

func TestPS14GateDecidePairAtomicOnLeftVersionGap(t *testing.T) {
	g := ingest.NewGate()
	// A standalone left v1 already committed on the left partition/record.
	seed := domain.Command{
		RequestID: "single-left-seed", Kind: domain.Upsert,
		ID:  domain.RecordID{Side: domain.Left, Source: "orders", Partition: "p0", Sequence: 1},
		Key: "acct-7", EventTime: 100, Version: 1,
	}
	if _, err := g.Decide(seed); err != nil {
		t.Fatal(err)
	}
	bad := ps14GatePair("pair-vgap", 1, 1, 3, 1) // left record at v1, asks v3
	_, err := g.DecidePair(bad)
	if !errors.Is(err, ingest.ErrVersionGap) {
		t.Fatalf("expected ErrVersionGap, got %v", err)
	}
	snap := g.Snapshot()
	if _, bound := snap.Requests["pair-vgap"]; bound {
		t.Fatalf("failed pair request was bound: %+v", snap.Requests)
	}
	if snap.Requests["single-left-seed"] != seed.Digest() {
		t.Fatalf("prior single binding lost: %+v", snap.Requests)
	}
	if snap.LastSequence["left/orders/p0"] != 1 {
		t.Fatalf("left sequence changed by failed pair: %+v", snap.LastSequence)
	}
	if snap.Versions[seed.ID.String()] != 1 {
		t.Fatalf("left version advanced by failed pair: %+v", snap.Versions)
	}
	if _, touched := snap.LastSequence["right/payments/p0"]; touched {
		t.Fatalf("right partition touched despite left failure: %+v", snap.LastSequence)
	}
	if _, touched := snap.Versions[bad.Right.ID.String()]; touched {
		t.Fatalf("right record touched despite left failure: %+v", snap.Versions)
	}
	// The legitimate next left version (v2) still advances independently.
	next := ps14GatePair("pair-v2", 1, 1, 2, 1)
	next.Left.Payload = map[string]string{"order": "amended"}
	if _, err = g.DecidePair(next); err != nil {
		t.Fatalf("legitimate v2 pair rejected: %v", err)
	}
}

func TestPS14GateDecidePairRejectsChangedContentUnderSameRequest(t *testing.T) {
	g := ingest.NewGate()
	pair := ps14GatePair("pair-reuse", 1, 1, 1, 1)
	if _, err := g.DecidePair(pair); err != nil {
		t.Fatal(err)
	}
	changed := pair
	changed.Right.Payload = map[string]string{"payment": "different-content"}
	_, err := g.DecidePair(changed)
	if !errors.Is(err, ingest.ErrRequestReuse) {
		t.Fatalf("expected ErrRequestReuse, got %v", err)
	}
	// A request id previously bound to a standalone command cannot become a pair.
	other := domain.Command{
		RequestID: "shared-id", Kind: domain.Upsert,
		ID:  domain.RecordID{Side: domain.Left, Source: "s", Partition: "p", Sequence: 1},
		Key: "k", EventTime: 1, Version: 1,
	}
	if _, err := g.Decide(other); err != nil {
		t.Fatal(err)
	}
	collision := ps14GatePair("shared-id", 2, 2, 1, 1)
	if _, err := g.DecidePair(collision); !errors.Is(err, ingest.ErrRequestReuse) {
		t.Fatalf("pair over single-bound request expected reuse error, got %v", err)
	}
}

func TestPS14GateDecidePairRejectsMalformedShape(t *testing.T) {
	g := ingest.NewGate()
	cases := map[string]domain.PairCommand{
		"missing request id": {RequestID: "", Left: ps14GatePair("x", 1, 1, 1, 1).Left, Right: ps14GatePair("x", 1, 1, 1, 1).Right},
		"left targets right": {RequestID: "shape-1", Left: domain.Command{Kind: domain.Upsert, ID: domain.RecordID{Side: domain.Right, Source: "s", Partition: "p", Sequence: 1}, Key: "k", Version: 1}, Right: domain.Command{Kind: domain.Upsert, ID: domain.RecordID{Side: domain.Right, Source: "s", Partition: "p", Sequence: 1}, Key: "k", Version: 1}},
		"right targets left": {RequestID: "shape-2", Left: domain.Command{Kind: domain.Upsert, ID: domain.RecordID{Side: domain.Left, Source: "s", Partition: "p", Sequence: 1}, Key: "k", Version: 1}, Right: domain.Command{Kind: domain.Upsert, ID: domain.RecordID{Side: domain.Left, Source: "s", Partition: "p", Sequence: 1}, Key: "k", Version: 1}},
		"empty key":          {RequestID: "shape-3", Left: domain.Command{Kind: domain.Upsert, ID: domain.RecordID{Side: domain.Left, Source: "s", Partition: "p", Sequence: 1}, Key: "", Version: 1}, Right: domain.Command{Kind: domain.Upsert, ID: domain.RecordID{Side: domain.Right, Source: "s", Partition: "p", Sequence: 1}, Key: "k", Version: 1}},
	}
	for name, pair := range cases {
		if _, err := g.DecidePair(pair); err == nil {
			t.Fatalf("%s: expected rejection", name)
		}
	}
	if snap := g.Snapshot(); len(snap.Requests) != 0 {
		t.Fatalf("malformed pairs bound requests: %+v", snap.Requests)
	}
}

func TestPS14GatePairsAdvanceSequencesAndVersionsIndependently(t *testing.T) {
	g := ingest.NewGate()
	p1 := ps14GatePair("p1", 1, 1, 1, 1)
	if _, err := g.DecidePair(p1); err != nil {
		t.Fatal(err)
	}
	// Second facts on both partitions: new record identities (sequence 2, v1).
	p2 := ps14GatePair("p2", 2, 2, 1, 1)
	if _, err := g.DecidePair(p2); err != nil {
		t.Fatalf("pair p2: %v", err)
	}
	// Amend the p1 records to version 2 inside another pair.
	p1V2 := ps14GatePair("p3", 1, 1, 2, 2)
	p1V2.Left.Payload = map[string]string{"order": "o-1-v2"}
	p1V2.Right.Payload = map[string]string{"payment": "p-1-v2"}
	if _, err := g.DecidePair(p1V2); err != nil {
		t.Fatalf("amendment pair: %v", err)
	}
	// Sequence gap on the left of a later pair must fail atomically.
	bad := ps14GatePair("p4", 4, 3, 1, 1)
	if _, err := g.DecidePair(bad); !errors.Is(err, ingest.ErrSequenceGap) {
		t.Fatalf("expected gap, got %v", err)
	}
	snap := g.Snapshot()
	if snap.LastSequence["left/orders/p0"] != 2 || snap.LastSequence["right/payments/p0"] != 2 {
		t.Fatalf("sequences moved by failed pair: %+v", snap.LastSequence)
	}
	if snap.Versions[p1.Left.ID.String()] != 2 || snap.Versions[p1.Right.ID.String()] != 2 {
		t.Fatalf("amendment versions wrong: %+v", snap.Versions)
	}
}
