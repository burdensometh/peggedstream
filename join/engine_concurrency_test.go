package join

import (
	"fmt"
	"math/rand"
	"sort"
	"sync"
	"testing"

	"peggedstream/domain"
	"peggedstream/frontier"
	"peggedstream/temporal"
)

func testWindow() domain.Window {
	return domain.Window{Before: 10, After: 10, LowerInclusive: true, UpperInclusive: true}
}

func newEngine(t *testing.T) (*Engine, *temporal.Index, *frontier.Tracker) {
	t.Helper()
	idx := temporal.NewIndex()
	f := frontier.NewTracker()
	e, err := New(testWindow(), "contract", idx, f)
	if err != nil {
		t.Fatal(err)
	}
	return e, idx, f
}

func recAt(side domain.Side, seq, version uint64, event int64, deleted bool) domain.Record {
	r := domain.Record{ID: domain.RecordID{Side: side, Source: string(side), Partition: "p0", Sequence: seq}, Key: "hot", EventTime: event, Version: version, Deleted: deleted}
	if !deleted {
		r.Payload = map[string]string{"v": fmt.Sprintf("%d", version)}
	}
	return r
}

// expectedMatches computes the join independently from the index's active
// records, using the same window and identity rules as the engine.
func expectedMatches(t *testing.T, idx *temporal.Index) map[string]domain.RecordRef {
	t.Helper()
	all := idx.AllActive()
	var lefts, rights []domain.Record
	for _, r := range all {
		if r.Deleted {
			continue
		}
		if r.ID.Side == domain.Left {
			lefts = append(lefts, r)
		} else {
			rights = append(rights, r)
		}
	}
	want := map[string]domain.RecordRef{}
	w := testWindow()
	for _, l := range lefts {
		for _, r := range rights {
			if l.Key != r.Key || !w.Contains(l.EventTime, r.EventTime) {
				continue
			}
			lr, rr := domain.Ref(l), domain.Ref(r)
			want[domain.StableOutputID(domain.MatchOutput, &lr, &rr, "contract")] = lr
		}
	}
	return want
}

func activeMatchIDs(e *Engine) map[string]struct{} {
	out := map[string]struct{}{}
	for id, o := range e.activeOutputs {
		if o.Kind == domain.MatchOutput {
			out[id] = struct{}{}
		}
	}
	return out
}

// TestConcurrentAmendAndDeleteRetractsEveryStaleMatch hammers one hot key
// from many goroutines. Every match produced for a superseded or deleted
// version must be retracted exactly once, and the surviving active matches
// must equal an independent oracle computed from the active index state.
func TestConcurrentAmendAndDeleteRetractsEveryStaleMatch(t *testing.T) {
	e, idx, _ := newEngine(t)
	const leftCount, rightCount = 40, 40
	// Dense times on one key so nearly every left/right pair initially joins.
	for i := 1; i <= leftCount; i++ {
		if _, err := e.Apply(recAt(domain.Left, uint64(i), 1, int64(i), false), 1); err != nil {
			t.Fatal(err)
		}
	}
	for i := 1; i <= rightCount; i++ {
		if _, err := e.Apply(recAt(domain.Right, uint64(i), 1, int64(i)+3, false), 1); err != nil {
			t.Fatal(err)
		}
	}
	initial := activeMatchIDs(e)
	if len(initial) == 0 {
		t.Fatal("expected an initial dense match set")
	}

	var mu sync.Mutex
	var produced []domain.Output
	var wg sync.WaitGroup
	apply := func(r domain.Record) {
		defer wg.Done()
		out, err := e.Apply(r, 2)
		if err != nil {
			t.Errorf("apply %s v%d: %v", r.ID.String(), r.Version, err)
			return
		}
		mu.Lock()
		produced = append(produced, out...)
		mu.Unlock()
	}
	// Half the records amend in place (same event time, new version), half
	// delete. Each record is owned by exactly one goroutine so versions stay
	// contiguous while the engine serializes the interleavings.
	for i := 1; i <= leftCount; i++ {
		wg.Add(1)
		if i%2 == 0 {
			go apply(recAt(domain.Left, uint64(i), 2, int64(i), true))
		} else {
			go apply(recAt(domain.Left, uint64(i), 2, int64(i), false))
		}
	}
	for i := 1; i <= rightCount; i++ {
		wg.Add(1)
		if i%2 == 1 {
			go apply(recAt(domain.Right, uint64(i), 2, int64(i)+3, true))
		} else {
			go apply(recAt(domain.Right, uint64(i), 2, int64(i)+3, false))
		}
	}
	wg.Wait()

	// Every historical match is either still active or retracted exactly once.
	retractionCount := map[string]int{}
	retractIDs := map[string]struct{}{}
	for _, o := range produced {
		if o.Kind == domain.RetractOutput {
			retractionCount[o.Retracts]++
			retractIDs[o.ID] = struct{}{}
			if _, wasProduced := initial[o.Retracts]; !wasProduced {
				// Could also retract a match produced during this phase; both
				// are acceptable, but it must currently be inactive.
				if _, stillActive := e.activeOutputs[o.Retracts]; stillActive {
					t.Fatalf("retraction target %s remains active", o.Retracts)
				}
			}
		}
	}
	for id := range initial {
		_, stillActive := e.activeOutputs[id]
		times := retractionCount[id]
		if stillActive && times != 0 {
			t.Fatalf("match %s both active and retracted", id)
		}
		if !stillActive && times != 1 {
			t.Fatalf("stale match %s retraction count=%d want 1", id, times)
		}
	}
	for id, times := range retractionCount {
		if times != 1 {
			t.Fatalf("match %s retracted %d times", id, times)
		}
	}

	// The surviving active matches must match the independent oracle exactly.
	want := expectedMatches(t, idx)
	got := activeMatchIDs(e)
	if len(got) != len(want) {
		t.Fatalf("active matches %d differ from oracle %d", len(got), len(want))
	}
	for id := range got {
		if _, ok := want[id]; !ok {
			t.Fatalf("unexpected active match %s not in oracle", id)
		}
	}
	for id := range want {
		if _, ok := got[id]; !ok {
			t.Fatalf("oracle match %s missing from engine outputs", id)
		}
	}
}

// buildChains returns independent per-record version chains so that shuffling
// the ready set preserves each chain's v1 -> v2 -> ... ordering while
// exercising arbitrary cross-record and cross-side interleavings.
func buildChains() [][]domain.Record {
	var chains [][]domain.Record
	mk := func(side domain.Side, seq uint64, base int64, ops ...bool) []domain.Record {
		chain := make([]domain.Record, 0, len(ops))
		for v, deleted := range ops {
			chain = append(chain, recAt(side, seq, uint64(v+1), base, deleted))
		}
		return chain
	}
	seq := uint64(1)
	for i := 0; i < 25; i++ {
		if i%3 == 0 {
			chains = append(chains, mk(domain.Left, seq, int64(i*4), false, true))
		} else {
			chains = append(chains, mk(domain.Left, seq, int64(i*4), false, false))
		}
		seq++
	}
	for i := 0; i < 25; i++ {
		// Mix amendments, deletes and delete-then-reinsert chains.
		switch i % 4 {
		case 0:
			chains = append(chains, mk(domain.Right, seq, int64(i*4)+3, false, true))
		case 1:
			chains = append(chains, mk(domain.Right, seq, int64(i*4)+3, false, false, true))
		case 2:
			chains = append(chains, mk(domain.Right, seq, int64(i*4)+3, false, true, false))
		default:
			chains = append(chains, mk(domain.Right, seq, int64(i*4)+3, false, false))
		}
		seq++
	}
	return chains
}

func replayOnce(t *testing.T, chains [][]domain.Record, seed int64) (map[string]struct{}, map[string]struct{}) {
	t.Helper()
	e, idx, _ := newEngine(t)
	rng := rand.New(rand.NewSource(seed))
	next := make([]int, len(chains))
	total := 0
	for _, c := range chains {
		total += len(c)
	}
	for applied := 0; applied < total; {
		var ready []int
		for i, n := range next {
			if n < len(chains[i]) {
				ready = append(ready, i)
			}
		}
		pick := ready[rng.Intn(len(ready))]
		r := chains[pick][next[pick]]
		next[pick]++
		if _, err := e.Apply(r, int64(applied+1)); err != nil {
			t.Fatalf("seed %d apply %s v%d: %v", seed, r.ID.String(), r.Version, err)
		}
		applied++
	}
	matches := activeMatchIDs(e)
	retractions := map[string]struct{}{}
	for id, o := range e.retractions {
		if o.Kind == domain.RetractOutput {
			retractions[id] = struct{}{}
			// A retraction is only well-formed when it targets a match built
			// purely from concrete input identities; no enumeration ordering
			// can enter either id.
			if o.Left == nil || o.Right == nil || o.Retracts == "" {
				t.Fatalf("seed %d malformed retraction %+v", seed, o)
			}
			wantID := domain.StableOutputID(domain.RetractOutput, o.Left, o.Right, "contract/"+o.Retracts)
			if wantID != id {
				t.Fatalf("seed %d retraction id not derived from inputs: %s", seed, id)
			}
		}
	}
	// Every run must satisfy the same order-independent oracle for the final
	// active match set.
	want := expectedMatches(t, idx)
	if len(matches) != len(want) {
		t.Fatalf("seed %d: active matches %d differ from oracle %d", seed, len(matches), len(want))
	}
	for id := range want {
		if _, ok := matches[id]; !ok {
			t.Fatalf("seed %d: oracle match %s missing", seed, id)
		}
	}
	// Retractions must be disjoint from still-active matches.
	for id := range retractions {
		if _, ok := e.activeOutputs[id]; ok {
			t.Fatalf("seed %d retraction id collides with an active output", seed)
		}
	}
	return matches, retractions
}

func TestOutputsAreOrderIndependentAcrossInterleavings(t *testing.T) {
	chains := buildChains()
	var baselineMatches map[string]struct{}
	for seed := int64(1); seed <= 12; seed++ {
		matches, retractions := replayOnce(t, chains, seed)
		if len(retractions) == 0 {
			t.Fatalf("seed %d expected retractions on an amending workload", seed)
		}
		if seed == 1 {
			baselineMatches = matches
			continue
		}
		// The final match identities are a function of input identities and
		// active versions only, so every interleaving converges on the same
		// set regardless of arrival order.
		if len(matches) != len(baselineMatches) {
			t.Fatalf("seed %d match set size drift", seed)
		}
		for id := range baselineMatches {
			if _, ok := matches[id]; !ok {
				t.Fatalf("seed %d missing stable match identity %s", seed, id)
			}
		}
	}
}

func TestAmendDeleteReinsertMaintainsOrderedCandidates(t *testing.T) {
	e, idx, _ := newEngine(t)
	r := recAt(domain.Right, 1, 1, 100, false)
	if _, err := e.Apply(r, 1); err != nil {
		t.Fatal(err)
	}
	if got := idx.Candidates(domain.Right, "hot", 90, 110, true, true); len(got) != 1 || got[0].Version != 1 {
		t.Fatalf("v1 candidate wrong: %+v", got)
	}
	if _, err := e.Apply(recAt(domain.Right, 1, 2, 100, true), 2); err != nil {
		t.Fatal(err)
	}
	if got := idx.Candidates(domain.Right, "hot", 90, 110, true, true); len(got) != 0 {
		t.Fatalf("deleted record still visible: %+v", got)
	}
	if _, err := e.Apply(recAt(domain.Right, 1, 3, 100, false), 3); err != nil {
		t.Fatal(err)
	}
	got := idx.Candidates(domain.Right, "hot", 90, 110, true, true)
	if len(got) != 1 || got[0].Version != 3 {
		t.Fatalf("reinserted candidate wrong: %+v", got)
	}
}

func TestStableMatchIdentitiesNeverDependOnEnumerationOrder(t *testing.T) {
	chains := buildChains()
	first, _ := replayOnce(t, chains, 101)
	second, _ := replayOnce(t, chains, 202)
	ids1 := make([]string, 0, len(first))
	for id := range first {
		ids1 = append(ids1, id)
	}
	sort.Strings(ids1)
	for id := range second {
		if _, ok := first[id]; !ok {
			t.Fatalf("identity %s present only in one interleaving", id)
		}
	}
	if len(second) != len(first) {
		t.Fatal("identity sets have different sizes")
	}
}
