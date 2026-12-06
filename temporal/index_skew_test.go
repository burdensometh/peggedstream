package temporal

import (
	"fmt"
	"sort"
	"testing"

	"peggedstream/domain"
)

// fullScanCandidates is the legacy candidate enumeration kept as an
// independent reference: it inspects every record id ever stored for the key
// and filters the active version by the window bounds. The optimized index
// must return exactly the same records in exactly the same order.
func fullScanCandidates(idx *Index, side domain.Side, key string, minTime, maxTime int64, minInclusive, maxInclusive bool) []domain.Record {
	ids := idx.byKey[side][key]
	out := make([]domain.Record, 0, len(ids))
	for id := range ids {
		history := idx.histories[id]
		record := history.Versions[history.Active]
		if record.Deleted {
			continue
		}
		lowOK := record.EventTime > minTime || (minInclusive && record.EventTime == minTime)
		highOK := record.EventTime < maxTime || (maxInclusive && record.EventTime == maxTime)
		if lowOK && highOK {
			out = append(out, cloneRecord(record))
		}
	}
	sort.Slice(out, func(i, j int) bool {
		if out[i].EventTime != out[j].EventTime {
			return out[i].EventTime < out[j].EventTime
		}
		return out[i].ID.String() < out[j].ID.String()
	})
	return out
}

func assertSameCandidates(t *testing.T, got, want []domain.Record, label string) {
	t.Helper()
	if len(got) != len(want) {
		t.Fatalf("%s: got %d candidates want %d", label, len(got), len(want))
	}
	for i := range got {
		if got[i].ID.String() != want[i].ID.String() || got[i].Version != want[i].Version ||
			got[i].EventTime != want[i].EventTime || got[i].Deleted != want[i].Deleted {
			t.Fatalf("%s: candidate %d diverges got %+v want %+v", label, i, got[i], want[i])
		}
	}
}

func buildSkewedIndex(t *testing.T, seed int64, hotRecords int) (*Index, []int64, int64) {
	t.Helper()
	rng := newRand(seed)
	idx := NewIndex()
	hotTimes := make([]int64, 0, hotRecords)
	// The event-time domain grows with the history, keeping record density
	// constant. A fixed-width window therefore selects a bounded slice while
	// the key history keeps growing, which is exactly the cost scaling the
	// ordered index is meant to isolate.
	span := int64(hotRecords * 1_000)
	put := func(side domain.Side, seq, version uint64, key string, event int64, deleted bool) {
		t.Helper()
		r := domain.Record{ID: domain.RecordID{Side: side, Source: "src", Partition: "p0", Sequence: seq}, Key: key, EventTime: event, Version: version, Deleted: deleted}
		if !deleted {
			r.Payload = map[string]string{"k": "v"}
		}
		if _, err := idx.Put(r); err != nil {
			t.Fatalf("put seq=%d v=%d: %v", seq, version, err)
		}
	}
	// One dominant hot key spanning a long event-time history.
	for i := 1; i <= hotRecords; i++ {
		event := rng.Int63n(span)
		hotTimes = append(hotTimes, event)
		put(domain.Right, uint64(i), 1, "hot", event, false)
	}
	// Cold keys keep the workload realistic without changing hot-key scaling.
	seq := uint64(hotRecords + 1)
	for k := 0; k < 50; k++ {
		for j := 0; j < 20; j++ {
			put(domain.Right, seq, 1, fmt.Sprintf("cold-%02d", k), rng.Int63n(span), false)
			seq++
		}
	}
	// Deterministic churn: amendments, deletes and re-inserts exercise the
	// ordered-index maintenance alongside the full history.
	for i := 1; i <= hotRecords; i++ {
		bucket := rng.Intn(10)
		event := hotTimes[i-1]
		switch {
		case bucket < 2: // amendment keeps the record live at the same slot
			put(domain.Right, uint64(i), 2, "hot", event, false)
		case bucket < 4: // deletion removes the slot
			put(domain.Right, uint64(i), 2, "hot", event, true)
			if rng.Intn(2) == 0 { // a later version can bring the record back
				put(domain.Right, uint64(i), 3, "hot", event, false)
			}
		}
	}
	sort.Slice(hotTimes, func(i, j int) bool { return hotTimes[i] < hotTimes[j] })
	return idx, hotTimes, span
}

func TestCandidatesSkewMatchesFullScanReference(t *testing.T) {
	idx, hotTimes, span := buildSkewedIndex(t, 20261206, 2_000)
	windows := make([][4]int64, 0, 64)
	// Windows anchored on real event times so endpoint rules are exercised.
	rng := newRand(99)
	for i := 0; i < 32; i++ {
		anchor := hotTimes[rng.Intn(len(hotTimes))]
		radius := int64(1 + rng.Intn(5_000))
		windows = append(windows, [4]int64{anchor - radius, anchor + radius, int64(rng.Intn(2)), int64(rng.Intn(2))})
	}
	// Exact-boundary and empty-slice edge cases.
	windows = append(windows,
		[4]int64{hotTimes[0], hotTimes[len(hotTimes)-1], 1, 1},
		[4]int64{hotTimes[0], hotTimes[len(hotTimes)-1], 0, 0},
		[4]int64{hotTimes[len(hotTimes)-1] + 10, hotTimes[len(hotTimes)-1] + 20, 1, 1},
	)
	compareAll := func(index *Index, label string) {
		t.Helper()
		for _, w := range windows {
			minInc, maxInc := w[2] == 1, w[3] == 1
			got := index.Candidates(domain.Right, "hot", w[0], w[1], minInc, maxInc)
			want := fullScanCandidates(index, domain.Right, "hot", w[0], w[1], minInc, maxInc)
			assertSameCandidates(t, got, want, label)
			// Deleted rows must never surface and active versions must win.
			for _, r := range got {
				if r.Deleted {
					t.Fatalf("%s: deleted record surfaced %+v", label, r)
				}
			}
		}
		// Cold keys remain reachable and equivalent to the scan.
		for k := 0; k < 10; k++ {
			key := fmt.Sprintf("cold-%02d", k)
			got := index.Candidates(domain.Right, key, 0, span, true, true)
			want := fullScanCandidates(index, domain.Right, key, 0, span, true, true)
			assertSameCandidates(t, got, want, label+"/"+key)
		}
		if got := index.Candidates(domain.Right, "unknown-key", 0, span, true, true); len(got) != 0 {
			t.Fatalf("%s: unknown key returned candidates", label)
		}
	}
	compareAll(idx, "live")

	// A restored index (checkpoint path) must behave identically without any
	// persisted ordered-index state: it is rebuilt from the histories.
	restored := Restore(idx.Snapshot())
	compareAll(restored, "restored")

	// The optimized path and reference must agree on the complete active set.
	liveActive := idx.AllActive()
	restoredActive := restored.AllActive()
	if len(liveActive) != len(restoredActive) {
		t.Fatalf("active set size changed across restore: %d vs %d", len(liveActive), len(restoredActive))
	}
}

// countRangeVisits reports how many treap nodes a bounded probe touches. It
// mirrors keyNode.collect while also counting traversed nodes.
func countRangeVisits(n *keyNode, minTime, maxTime int64, minInclusive, maxInclusive bool) int {
	if n == nil {
		return 0
	}
	lowOK := n.entry.EventTime > minTime || (minInclusive && n.entry.EventTime == minTime)
	highOK := n.entry.EventTime < maxTime || (maxInclusive && n.entry.EventTime == maxTime)
	visits := 1
	if lowOK {
		visits += countRangeVisits(n.left, minTime, maxTime, minInclusive, maxInclusive)
	}
	if highOK {
		visits += countRangeVisits(n.right, minTime, maxTime, minInclusive, maxInclusive)
	}
	return visits
}

func TestCandidatesCostGrowsWithWindowNotHistory(t *testing.T) {
	sizes := []int{1_000, 2_000, 4_000, 8_000, 16_000}
	type measurement struct {
		history, hits, scanPool, treeVisits int
	}
	results := make([]measurement, 0, len(sizes))
	for _, n := range sizes {
		idx, hotTimes, _ := buildSkewedIndex(t, int64(700+n), n)
		// Narrow window around a fixed middle anchor: with constant density it
		// always selects a small, bounded slice of the hot key regardless of
		// the growing total history.
		anchor := hotTimes[len(hotTimes)/2]
		minTime, maxTime := anchor-250, anchor+250
		tr := idx.ordered[domain.Right].trees["hot"]
		if tr == nil {
			t.Fatal("hot key tree missing")
		}
		treeVisits := countRangeVisits(tr.root, minTime, maxTime, true, true)
		got := idx.Candidates(domain.Right, "hot", minTime, maxTime, true, true)
		want := fullScanCandidates(idx, domain.Right, "hot", minTime, maxTime, true, true)
		assertSameCandidates(t, got, want, fmt.Sprintf("size=%d", n))
		results = append(results, measurement{
			history:    len(idx.byKey[domain.Right]["hot"]),
			hits:       len(got),
			scanPool:   len(idx.byKey[domain.Right]["hot"]),
			treeVisits: treeVisits,
		})
	}
	first, last := results[0], results[len(results)-1]
	// The legacy scan enumerates the whole key history, so its pool grows
	// linearly (16x over the size ladder).
	if last.scanPool < first.scanPool*8 {
		t.Fatalf("full-scan pool did not grow with history: %+v -> %+v", first, last)
	}
	// The ordered probe stays near O(log n + hits): history grows 16x while
	// node visits move only by the log term and the hit count stays bounded.
	if last.treeVisits >= first.treeVisits*4 {
		t.Fatalf("tree probe cost tracked history instead of window: %+v -> %+v", first, last)
	}
	// Constant density plus a fixed-width window keeps the hit count bounded
	// even as the key history grows sixteenfold.
	if last.hits == 0 || last.hits > 16 {
		t.Fatalf("window hit count should stay small and non-empty: %+v -> %+v", first, last)
	}
	t.Logf("history growth %d->%d (%.1fx); full-scan pool %.1fx; tree visits %d->%d (%.2fx); hits %d->%d",
		first.history, last.history, float64(last.history)/float64(first.history),
		float64(last.scanPool)/float64(first.scanPool),
		first.treeVisits, last.treeVisits, float64(last.treeVisits)/float64(first.treeVisits),
		first.hits, last.hits)
}

var benchmarkSizes = []int{10_000, 50_000}

func buildBenchIndex(b *testing.B, n int) (*Index, int64, int64) {
	b.Helper()
	idx := NewIndex()
	rng := newRand(424242)
	for i := 1; i <= n; i++ {
		event := rng.Int63n(10_000_000)
		r := domain.Record{ID: domain.RecordID{Side: domain.Right, Source: "src", Partition: "p0", Sequence: uint64(i)}, Key: "hot", EventTime: event, Version: 1, Payload: map[string]string{"k": "v"}}
		if _, err := idx.Put(r); err != nil {
			b.Fatal(err)
		}
	}
	// A window narrow enough to select only a handful of the hot-key records.
	return idx, 5_000_000 - 500, 5_000_000 + 500
}

func BenchmarkCandidatesIndexed(b *testing.B) {
	for _, n := range benchmarkSizes {
		idx, minTime, maxTime := buildBenchIndex(b, n)
		b.Run(fmt.Sprintf("history=%d", n), func(b *testing.B) {
			var sink int
			for i := 0; i < b.N; i++ {
				sink += len(idx.Candidates(domain.Right, "hot", minTime, maxTime, true, true))
			}
			_ = sink
		})
	}
}

func BenchmarkCandidatesFullScan(b *testing.B) {
	for _, n := range benchmarkSizes {
		idx, minTime, maxTime := buildBenchIndex(b, n)
		b.Run(fmt.Sprintf("history=%d", n), func(b *testing.B) {
			var sink int
			for i := 0; i < b.N; i++ {
				sink += len(fullScanCandidates(idx, domain.Right, "hot", minTime, maxTime, true, true))
			}
			_ = sink
		})
	}
}

func BenchmarkPutHotKey(b *testing.B) {
	for _, n := range []int{1_000, 10_000} {
		b.Run(fmt.Sprintf("history=%d", n), func(b *testing.B) {
			rng := newRand(int64(n))
			for i := 0; i < b.N; i++ {
				idx := NewIndex()
				for j := 1; j <= n; j++ {
					r := domain.Record{ID: domain.RecordID{Side: domain.Right, Source: "src", Partition: "p0", Sequence: uint64(j)}, Key: "hot", EventTime: rng.Int63n(10_000_000), Version: 1, Payload: map[string]string{"k": "v"}}
					if _, err := idx.Put(r); err != nil {
						b.Fatal(err)
					}
				}
			}
		})
	}
}
