package runtime

import (
	"path/filepath"
	"sort"
	"strings"
	"testing"
	"time"

	"peggedstream/domain"
)

func TestRuntimeAsOfReopenMatchesFreshComputation(t *testing.T) {
	newConfig := func(dir string) Config {
		return Config{DataDir: dir, Contract: "asof", Mode: domain.JoinModeAsOf, Window: domain.Window{Before: 1000, After: 1000, LowerInclusive: true, UpperInclusive: true}}
	}
	clock := func() time.Time { return time.Unix(0, 100) }
	commands := asOfWorkload()

	runAll := func(dir string, checkpointAfter int) *Runtime {
		rt, err := Open(newConfig(dir), clock)
		if err != nil {
			t.Fatal(err)
		}
		for i, command := range commands {
			if _, err := rt.Ingest(command); err != nil {
				t.Fatal(err)
			}
			if checkpointAfter == i {
				if _, err := rt.Checkpoint(); err != nil {
					t.Fatal(err)
				}
			}
		}
		return rt
	}

	freshDir := filepath.Join(t.TempDir(), "fresh")
	fresh := runAll(freshDir, -1)
	checkpointed := runAll(filepath.Join(t.TempDir(), "cp"), 3)

	if got, want := activeSignature(checkpointed), activeSignature(fresh); got != want {
		t.Fatalf("checkpoint/replay diverged from fresh computation:\n got %s\nwant %s", got, want)
	}
	if got, want := len(checkpointed.Outputs()), len(fresh.Outputs()); got != want {
		t.Fatalf("output count diverged: got %d want %d", got, want)
	}
}

// asOfWorkload drives a right record forward, a left record that selects it,
// then a right amendment and delete that must re-key the left's selection.
func asOfWorkload() []domain.Command {
	id := func(side domain.Side, sequence uint64) domain.RecordID {
		return domain.RecordID{Side: side, Source: string(side), Partition: "p", Sequence: sequence}
	}
	cmd := func(req string, kind domain.CommandKind, side domain.Side, sequence, version uint64, event int64) domain.Command {
		return domain.Command{RequestID: req, Kind: kind, ID: id(side, sequence), Key: "k", EventTime: event, Version: version}
	}
	return []domain.Command{
		cmd("r1v1", domain.Upsert, domain.Right, 1, 1, 80),
		cmd("r2v1", domain.Upsert, domain.Right, 2, 1, 95),
		cmd("l1v1", domain.Upsert, domain.Left, 1, 1, 100),
		cmd("r2v2", domain.Upsert, domain.Right, 2, 2, 95),
		cmd("r2v3", domain.Delete, domain.Right, 2, 3, 95),
		cmd("l1v2", domain.Upsert, domain.Left, 1, 2, 100),
	}
}

func activeSignature(rt *Runtime) string {
	var matches []string
	for _, out := range rt.Outputs() {
		if out.Kind != domain.MatchOutput {
			continue
		}
		matches = append(matches, out.Left.String()+"->"+out.Right.String())
	}
	sort.Strings(matches)
	return strings.Join(matches, ",")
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
