package runtime

import (
	"fmt"
	"math/rand"
	"path/filepath"
	"sort"
	"testing"
	"time"

	"peggedstream/domain"
)

type inputEvent struct {
	cmd domain.Command
}

// buildSkewChains builds one hot key with a long, dense event-time history on
// both sides plus amend/delete/reinsert chains. Returning per-record chains
// lets each replay pick arbitrary cross-record interleavings while keeping
// every version chain contiguous (the gate requires v1, v2, ... in order).
func buildSkewChains(seed int64, recordsPerSide int) ([][]inputEvent, int64) {
	rng := rand.New(rand.NewSource(seed))
	span := int64(recordsPerSide * 100)
	var chains [][]inputEvent
	build := func(side domain.Side, source string) {
		for seq := 1; seq <= recordsPerSide; seq++ {
			event := rng.Int63n(span) + 1
			base := domain.RecordID{Side: side, Source: source, Partition: "p0", Sequence: uint64(seq)}
			mk := func(version uint64, kind domain.CommandKind, request string) inputEvent {
				ev := inputEvent{cmd: domain.Command{
					RequestID: request, Kind: kind, ID: base, Key: "hot",
					EventTime: event, Version: version,
				}}
				if kind == domain.Upsert {
					ev.cmd.Payload = map[string]string{"v": fmt.Sprintf("%d", version)}
				}
				return ev
			}
			chain := []inputEvent{mk(1, domain.Upsert, fmt.Sprintf("%s-%d-v1", source, seq))}
			switch seq % 5 {
			case 0: // amendment
				chain = append(chain, mk(2, domain.Upsert, fmt.Sprintf("%s-%d-v2", source, seq)))
			case 1: // deletion
				chain = append(chain, mk(2, domain.Delete, fmt.Sprintf("%s-%d-del", source, seq)))
			case 2: // delete then reinsert
				chain = append(chain, mk(2, domain.Delete, fmt.Sprintf("%s-%d-del", source, seq)))
				chain = append(chain, mk(3, domain.Upsert, fmt.Sprintf("%s-%d-v3", source, seq)))
			}
			chains = append(chains, chain)
		}
	}
	build(domain.Left, "orders")
	build(domain.Right, "payments")
	return chains, span
}

func replayChains(t *testing.T, rt *Runtime, chains [][]inputEvent, seed int64) {
	t.Helper()
	rng := rand.New(rand.NewSource(seed))
	// First versions must arrive in contiguous partition-sequence order (the
	// gate enforces this); later versions can interleave arbitrarily. Split
	// each chain into its v1 prefix and the remaining amendments.
	phase2 := make([]inputEvent, 0)
	for _, chain := range chains {
		if _, err := rt.Ingest(chain[0].cmd); err != nil {
			t.Fatalf("seed %d ingest %s: %v", seed, chain[0].cmd.RequestID, err)
		}
		phase2 = append(phase2, chain[1:]...)
	}
	rng.Shuffle(len(phase2), func(i, j int) { phase2[i], phase2[j] = phase2[j], phase2[i] })
	// The shuffle may split multi-step chains (delete v2 then reinsert v3),
	// whose versions must remain contiguous. Stable-sort by version level so
	// all v2 commands precede all v3 commands while keeping each chain's
	// order; cross-record interleaving stays effectively arbitrary.
	sort.SliceStable(phase2, func(i, j int) bool { return phase2[i].cmd.Version < phase2[j].cmd.Version })
	for _, ev := range phase2 {
		if _, err := rt.Ingest(ev.cmd); err != nil {
			t.Fatalf("seed %d ingest %s: %v", seed, ev.cmd.RequestID, err)
		}
	}
}

func outputSignature(outputs []domain.Output) string {
	ids := make([]string, 0, len(outputs))
	for _, o := range outputs {
		ids = append(ids, string(o.Kind)+":"+o.ID)
	}
	sort.Strings(ids)
	out := ""
	for _, id := range ids {
		out += id + "\n"
	}
	return out
}

func matchSet(outputs []domain.Output) map[string]domain.Output {
	m := map[string]domain.Output{}
	for _, o := range outputs {
		if o.Kind == domain.MatchOutput {
			m[o.ID] = o
		}
	}
	return m
}

func TestCheckpointReopenReplaysSameOrderIndependentResult(t *testing.T) {
	const recordsPerSide = 120
	chains, span := buildSkewChains(20261206, recordsPerSide)
	window := domain.Window{Before: 25, After: 25, LowerInclusive: true, UpperInclusive: true}
	config := Config{DataDir: filepath.Join(t.TempDir(), "data"), Contract: "skew", Window: window}
	clock := func() time.Time { return time.Unix(0, 1) }

	rt, err := Open(config, clock)
	if err != nil {
		t.Fatal(err)
	}
	replayChains(t, rt, chains, 11)
	advanceFrontier(t, rt, domain.Left, "orders", span+100)
	advanceFrontier(t, rt, domain.Right, "payments", span+100)
	before := rt.Outputs()
	beforeSig := outputSignature(before)

	if _, err := rt.Checkpoint(); err != nil {
		t.Fatal(err)
	}
	// Reopen: recovery replays only the uncovered WAL tail and rebuilds the
	// ordered temporal index from the checkpointed histories.
	reopened, err := Open(config, clock)
	if err != nil {
		t.Fatal(err)
	}
	after := reopened.Outputs()
	if got := outputSignature(after); got != beforeSig {
		t.Fatalf("reopen changed outputs\nbefore=%s\nafter=%s", beforeSig, got)
	}
	// The complete set of durable output ids must reconcile with the outbox.
	for _, o := range after {
		if !reopened.outbox.ContainsOutput(o.ID) {
			t.Fatalf("output %s missing from durable outbox after reopen", o.ID)
		}
	}

	// A second process replaying the same commands in a different interleaving
	// must converge on the same final match identities (order independence).
	config2 := Config{DataDir: filepath.Join(t.TempDir(), "data"), Contract: "skew", Window: window}
	other, err := Open(config2, clock)
	if err != nil {
		t.Fatal(err)
	}
	replayChains(t, other, chains, 97)
	advanceFrontier(t, other, domain.Left, "orders", span+100)
	advanceFrontier(t, other, domain.Right, "payments", span+100)
	beforeMatches := matchSet(before)
	otherMatches := matchSet(other.Outputs())
	if len(otherMatches) != len(beforeMatches) {
		t.Fatalf("interleaving changed match count: %d vs %d", len(otherMatches), len(beforeMatches))
	}
	for id, o := range beforeMatches {
		o2, ok := otherMatches[id]
		if !ok {
			t.Fatalf("match identity %s absent after reordered replay", id)
		}
		if (o.Left == nil) != (o2.Left == nil) || (o.Right == nil) != (o2.Right == nil) ||
			(o.Left != nil && o.Left.String() != o2.Left.String()) ||
			(o.Right != nil && o.Right.String() != o2.Right.String()) {
			t.Fatalf("match %s references different record versions across replays", id)
		}
	}
}

func advanceFrontier(t *testing.T, rt *Runtime, side domain.Side, source string, position int64) {
	t.Helper()
	cmd := FrontierCommand{Action: "register", Side: side, Source: source, Partition: "p0", Generation: 1, Position: 0}
	if _, err := rt.ApplyFrontier(cmd); err != nil {
		t.Fatal(err)
	}
	cmd.Action = "advance"
	cmd.Position = position
	if _, err := rt.ApplyFrontier(cmd); err != nil {
		t.Fatal(err)
	}
}

// TestConcurrentIngestOnHotKeySerializesWithoutLosingRetractions drives the
// full runtime concurrently (gate, WAL, temporal index, join, outbox).
func TestConcurrentIngestOnHotKeySerializesWithoutLosingRetractions(t *testing.T) {
	config := Config{DataDir: filepath.Join(t.TempDir(), "data"), Contract: "concurrent",
		Window: domain.Window{Before: 20, After: 20, LowerInclusive: true, UpperInclusive: true}}
	rt, err := Open(config, func() time.Time { return time.Unix(0, 1) })
	if err != nil {
		t.Fatal(err)
	}
	// Dense initial match set on the hot key.
	for i := 1; i <= 30; i++ {
		mustIngest(t, rt, domain.Upsert, domain.Left, "orders", uint64(i), 1, int64(i), "l")
		mustIngest(t, rt, domain.Upsert, domain.Right, "payments", uint64(i), 1, int64(i)+5, "r")
	}
	type job struct {
		side    domain.Side
		source  string
		seq     uint64
		version uint64
		kind    domain.CommandKind
		event   int64
	}
	var jobs []job
	for i := 1; i <= 30; i++ {
		if i%2 == 0 {
			jobs = append(jobs, job{domain.Left, "orders", uint64(i), 2, domain.Delete, int64(i)})
		} else {
			jobs = append(jobs, job{domain.Left, "orders", uint64(i), 2, domain.Upsert, int64(i)})
		}
		if i%2 == 1 {
			jobs = append(jobs, job{domain.Right, "payments", uint64(i), 2, domain.Delete, int64(i) + 5})
		} else {
			jobs = append(jobs, job{domain.Right, "payments", uint64(i), 2, domain.Upsert, int64(i) + 5})
		}
	}
	done := make(chan struct{}, len(jobs))
	for _, j := range jobs {
		j := j
		go func() {
			defer func() { done <- struct{}{} }()
			mustIngest(t, rt, j.kind, j.side, j.source, j.seq, j.version, j.event, j.source)
		}()
	}
	for range jobs {
		<-done
	}
	// Every active match must reference only current versions and no deleted
	// record; every replaced/deleted version's match must have been retracted.
	index := rt.index
	for _, o := range rt.Outputs() {
		if o.Kind != domain.MatchOutput {
			continue
		}
		for _, ref := range []*domain.RecordRef{o.Left, o.Right} {
			if ref == nil {
				continue
			}
			active, ok := index.Active(ref.ID)
			if !ok || active.Deleted || active.Version != ref.Version {
				t.Fatalf("active output %s references stale/deleted ref %s", o.ID, ref.String())
			}
		}
	}
	// Reopening must reproduce the exact output set after concurrent writes.
	if _, err := rt.Checkpoint(); err != nil {
		t.Fatal(err)
	}
	reopened, err := Open(config, func() time.Time { return time.Unix(0, 1) })
	if err != nil {
		t.Fatal(err)
	}
	if outputSignature(reopened.Outputs()) != outputSignature(rt.Outputs()) {
		t.Fatal("concurrent-then-reopen output signature drift")
	}
}

func mustIngest(t *testing.T, rt *Runtime, kind domain.CommandKind, side domain.Side, source string, seq, version uint64, event int64, prefix string) {
	t.Helper()
	request := fmt.Sprintf("%s-%d-v%d", prefix, seq, version)
	if kind == domain.Delete {
		request = fmt.Sprintf("%s-%d-del%d", prefix, seq, version)
	}
	cmd := domain.Command{
		RequestID: request, Kind: kind,
		ID:  domain.RecordID{Side: side, Source: source, Partition: "p0", Sequence: seq},
		Key: "hot", EventTime: event, Version: version,
	}
	if kind == domain.Upsert {
		cmd.Payload = map[string]string{"v": fmt.Sprintf("%d", version)}
	}
	if _, err := rt.Ingest(cmd); err != nil {
		t.Errorf("ingest %s: %v", request, err)
	}
}
