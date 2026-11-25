package ingest

import (
	"errors"
	"testing"

	"peggedstream/domain"
)

func command(request string, sequence, version uint64) domain.Command {
	return domain.Command{RequestID: request, Kind: domain.Upsert, ID: domain.RecordID{Side: domain.Left, Source: "orders", Partition: "p0", Sequence: sequence}, Key: "acct-7", EventTime: 100, Version: version, Payload: map[string]string{"amount": "12"}}
}

func TestGateSequenceVersionAndRequestIdentity(t *testing.T) {
	g := NewGate()
	first := command("r1", 1, 1)
	if _, err := g.Decide(first); err != nil {
		t.Fatal(err)
	}
	decision, err := g.Decide(first)
	if err != nil || !decision.Duplicate {
		t.Fatalf("duplicate decision=%+v err=%v", decision, err)
	}
	changed := first
	changed.Payload = map[string]string{"amount": "13"}
	if _, err = g.Decide(changed); !errors.Is(err, ErrRequestReuse) {
		t.Fatalf("expected request reuse, got %v", err)
	}
	if _, err = g.Decide(command("r2", 1, 3)); !errors.Is(err, ErrVersionGap) {
		t.Fatalf("expected version gap, got %v", err)
	}
	if _, err = g.Decide(command("r3", 3, 1)); !errors.Is(err, ErrSequenceGap) {
		t.Fatalf("expected sequence gap, got %v", err)
	}
	if _, err = g.Decide(command("r4", 1, 2)); err != nil {
		t.Fatal(err)
	}
	if _, err = g.Decide(command("r5", 2, 1)); err != nil {
		t.Fatal(err)
	}
}
