package runtime

import (
	"path/filepath"
	"peggedstream/domain"
	"testing"
	"time"
)

func leftCommand(request string, sequence, version uint64, key string, event int64) domain.Command {
	return domain.Command{RequestID: request, Kind: domain.Upsert, ID: domain.RecordID{Side: domain.Left, Source: "l", Partition: "p", Sequence: sequence}, Key: key, EventTime: event, Version: version, Payload: map[string]string{"v": "x"}}
}
func rightCommand(request string, sequence uint64, key string, event int64) domain.Command {
	return domain.Command{RequestID: request, Kind: domain.Upsert, ID: domain.RecordID{Side: domain.Right, Source: "r", Partition: "p", Sequence: sequence}, Key: key, EventTime: event, Version: 1, Payload: map[string]string{"v": "y"}}
}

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

func matchIDs(rt *Runtime) map[string]bool {
	out := map[string]bool{}
	for _, value := range rt.Outputs() {
		if value.Kind == domain.MatchOutput {
			out[value.ID] = true
		}
	}
	return out
}

func activeCount(outputs []domain.Output) int {
	count := 0
	for _, value := range outputs {
		if value.Kind == domain.MatchOutput {
			count++
		}
	}
	return count
}

// A re-key must be published in one batch, ordered retractions first, and
// must remain consistent after a WAL-only replay and after a snapshot
// reopen. Evidence must let both sides be checked by stable input identity.
func TestRekeyReplayAndSnapshotEvidence(t *testing.T) {
	dir := filepath.Join(t.TempDir(), "data")
	now := time.Unix(0, 100)
	clock := func() time.Time { return now }
	config := Config{DataDir: dir, Contract: "rekey", Window: domain.Window{Before: 10, After: 10, LowerInclusive: true, UpperInclusive: true}}
	rt, err := Open(config, clock)
	if err != nil {
		t.Fatal(err)
	}
	oldPeer := rightCommand("r-old", 1, "old", 105)
	newPeer := rightCommand("r-new", 2, "new", 104)
	leftV1 := leftCommand("l-v1", 1, 1, "old", 100)
	for _, command := range []domain.Command{oldPeer, newPeer, leftV1} {
		if _, err = rt.Ingest(command); err != nil {
			t.Fatal(err)
		}
	}
	oldMatches := matchIDs(rt)
	if len(oldMatches) != 1 {
		t.Fatalf("expected one initial match, got %+v", oldMatches)
	}
	var oldMatchID string
	for id := range oldMatches {
		oldMatchID = id
	}

	now = time.Unix(0, 200)
	leftV2 := leftCommand("l-v2", 1, 2, "new", 100)
	batch, err := rt.Ingest(leftV2)
	if err != nil {
		t.Fatal(err)
	}
	if len(batch.Events) != 2 || batch.Events[0].Kind != domain.RetractOutput || batch.Events[0].Retracts != oldMatchID || batch.Events[1].Kind != domain.MatchOutput {
		t.Fatalf("rekey batch not retract-then-match: %+v", batch)
	}
	if activeCount(rt.Outputs()) != 1 {
		t.Fatalf("rekey left extra active matches: %+v", rt.Outputs())
	}

	// Reopen with no checkpoint: everything must replay from the WAL.
	replayed, err := Open(config, clock)
	if err != nil {
		t.Fatal(err)
	}
	replayedMatches := matchIDs(replayed)
	if len(replayedMatches) != 1 {
		t.Fatalf("replayed matches %+v", replayedMatches)
	}
	for id := range replayedMatches {
		if oldMatches[id] {
			t.Fatalf("replay resurrected the old-key match %s", id)
		}
	}
	if got := replayed.Evidence(domain.Ref(domain.RecordFromCommand(leftV2)).String()); len(got) == 0 {
		t.Fatalf("re-keyed identity lost evidence")
	} else {
		hasProduced := false
		for _, edge := range got {
			if edge.Kind == "produced" && replayedMatches[edge.To] {
				hasProduced = true
			}
		}
		if !hasProduced {
			t.Fatalf("re-keyed identity has no evidence to its new match: %+v", got)
		}
	}

	// Snapshot reopen must reconcile the two input sides by stable identity.
	if _, err = replayed.Checkpoint(); err != nil {
		t.Fatal(err)
	}
	reopened, err := Open(config, clock)
	if err != nil {
		t.Fatal(err)
	}
	if len(matchIDs(reopened)) != 1 {
		t.Fatalf("snapshot reopen matches %+v", matchIDs(reopened))
	}
	for _, command := range []domain.Command{leftV2, oldPeer} {
		ref := domain.Ref(domain.RecordFromCommand(command)).String()
		if edges := reopened.Evidence(ref); len(edges) == 0 {
			t.Fatalf("no evidence for stable input identity %s", ref)
		}
	}
	// The old key must not appear as a live match identity after reopen.
	if activeCount(reopened.Outputs()) != 1 {
		t.Fatalf("snapshot reopen duplicated matches: %+v", reopened.Outputs())
	}
}
