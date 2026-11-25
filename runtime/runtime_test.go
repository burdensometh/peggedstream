package runtime

import (
	"path/filepath"
	"peggedstream/domain"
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
