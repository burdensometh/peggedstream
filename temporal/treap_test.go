package temporal

import (
	"fmt"
	"math/rand"
	"testing"
)

func inOrderEntries(n *keyNode, dst []keyEntry) []keyEntry {
	if n == nil {
		return dst
	}
	dst = inOrderEntries(n.left, dst)
	dst = append(dst, n.entry)
	dst = inOrderEntries(n.right, dst)
	return dst
}

func assertBSTAndHeap(t *testing.T, n *keyNode) {
	t.Helper()
	if n == nil {
		return
	}
	if n.left != nil {
		if !n.left.entry.less(n.entry) {
			t.Fatalf("BST order broken: %+v !< %+v", n.left.entry, n.entry)
		}
		if n.left.prio > n.prio {
			t.Fatalf("heap order broken: left child outranks parent")
		}
		assertBSTAndHeap(t, n.left)
	}
	if n.right != nil {
		if !n.entry.less(n.right.entry) {
			t.Fatalf("BST order broken: %+v !< %+v", n.entry, n.right.entry)
		}
		if n.right.prio > n.prio {
			t.Fatalf("heap order broken: right child outranks parent")
		}
		assertBSTAndHeap(t, n.right)
	}
}

func treeDepth(n *keyNode) int {
	if n == nil {
		return 0
	}
	d := 1 + treeDepth(n.left)
	if r := 1 + treeDepth(n.right); r > d {
		d = r
	}
	return d
}

func TestTreapInsertKeepsBSTAndHeapAndSortedOrder(t *testing.T) {
	rng := rand.New(rand.NewSource(42))
	tr := &keyTree{}
	want := map[keyEntry]struct{}{}
	const n = 500
	for i := 0; i < n; i++ {
		e := keyEntry{EventTime: rng.Int63n(1000), RecordID: fmt.Sprintf("id-%04d", rng.Intn(1000))}
		tr.insert(e)
		want[e] = struct{}{}
		assertBSTAndHeap(t, tr.root)
		if tr.len() != len(want) {
			t.Fatalf("size %d want %d after insert %+v", tr.len(), len(want), e)
		}
	}
	got := inOrderEntries(tr.root, nil)
	if len(got) != len(want) {
		t.Fatalf("in-order length %d want %d", len(got), len(want))
	}
	for i := 1; i < len(got); i++ {
		if !got[i-1].less(got[i]) {
			t.Fatalf("in-order traversal not sorted at %d: %+v >= %+v", i, got[i-1], got[i])
		}
	}
	for _, e := range got {
		if _, ok := want[e]; !ok {
			t.Fatalf("unexpected entry in traversal %+v", e)
		}
	}
	// Duplicate inserts are identity no-ops.
	before := tr.len()
	for e := range want {
		tr.insert(e)
		if tr.len() != before {
			t.Fatal("duplicate insert changed tree size")
		}
	}
}

func TestTreapRemoveLeavesOrderedTree(t *testing.T) {
	rng := rand.New(rand.NewSource(7))
	tr := &keyTree{}
	all := make([]keyEntry, 0, 300)
	seen := map[keyEntry]struct{}{}
	for i := 0; i < 300; i++ {
		e := keyEntry{EventTime: rng.Int63n(500), RecordID: fmt.Sprintf("id-%04d", rng.Intn(300))}
		if _, ok := seen[e]; ok {
			continue
		}
		seen[e] = struct{}{}
		all = append(all, e)
		tr.insert(e)
	}
	// Removing a missing entry does nothing.
	tr.remove(keyEntry{EventTime: -1, RecordID: "ghost"})
	if tr.len() != len(all) {
		t.Fatalf("ghost removal changed size: %d want %d", tr.len(), len(all))
	}
	rng.Shuffle(len(all), func(i, j int) { all[i], all[j] = all[j], all[i] })
	remaining := map[keyEntry]struct{}{}
	for _, e := range all {
		remaining[e] = struct{}{}
	}
	for i, e := range all {
		tr.remove(e)
		delete(remaining, e)
		assertBSTAndHeap(t, tr.root)
		if tr.len() != len(all)-i-1 {
			t.Fatalf("size %d want %d after remove", tr.len(), len(all)-i-1)
		}
		got := inOrderEntries(tr.root, nil)
		if len(got) != len(remaining) {
			t.Fatalf("in-order length %d want %d", len(got), len(remaining))
		}
		for _, g := range got {
			if _, ok := remaining[g]; !ok {
				t.Fatalf("removed or missing entry returned %+v", g)
			}
		}
	}
	if tr.root != nil {
		t.Fatal("tree root should be nil after removing every entry")
	}
}

func TestTreapCollectBoundsAndInclusiveEndpoints(t *testing.T) {
	tr := &keyTree{}
	times := []int64{5, 10, 10, 15, 20, 25}
	for i, tm := range times {
		tr.insert(keyEntry{EventTime: tm, RecordID: fmt.Sprintf("id-%02d", i)})
	}
	cases := []struct {
		name                       string
		minTime, maxTime           int64
		minInclusive, maxInclusive bool
		wantTimes                  []int64
	}{
		{"exclusive both", 10, 20, false, false, []int64{15}},
		{"inclusive both", 10, 20, true, true, []int64{10, 10, 15, 20}},
		{"inclusive lower only", 10, 20, true, false, []int64{10, 10, 15}},
		{"inclusive upper only", 10, 20, false, true, []int64{15, 20}},
		{"empty slice", 11, 14, true, true, nil},
		{"full range", 0, 30, true, true, []int64{5, 10, 10, 15, 20, 25}},
	}
	for _, tc := range cases {
		got := tr.root.collect(tc.minTime, tc.maxTime, tc.minInclusive, tc.maxInclusive, nil)
		if len(got) != len(tc.wantTimes) {
			t.Fatalf("%s: got %d entries %+v want %d", tc.name, len(got), got, len(tc.wantTimes))
		}
		for i, e := range got {
			if e.EventTime != tc.wantTimes[i] {
				t.Fatalf("%s: entry %d time %d want %d", tc.name, i, e.EventTime, tc.wantTimes[i])
			}
		}
	}
}

func TestTreapPrioritiesAreDeterministic(t *testing.T) {
	e := keyEntry{EventTime: 123, RecordID: "left/s/p/00000000000000000007"}
	if entryPriority(e) != entryPriority(e) {
		t.Fatal("priority not stable for the same entry")
	}
	other := keyEntry{EventTime: 123, RecordID: "left/s/p/00000000000000000008"}
	if entryPriority(e) == entryPriority(other) {
		t.Fatal("distinct entries should normally receive distinct priorities")
	}
	// Rebuilding from the same insertion set yields an identical tree.
	rng := rand.New(rand.NewSource(99))
	first, second := &keyTree{}, &keyTree{}
	for i := 0; i < 200; i++ {
		e := keyEntry{EventTime: rng.Int63n(10_000), RecordID: fmt.Sprintf("id-%04d", i)}
		first.insert(e)
	}
	rng = rand.New(rand.NewSource(99))
	for i := 0; i < 200; i++ {
		e := keyEntry{EventTime: rng.Int63n(10_000), RecordID: fmt.Sprintf("id-%04d", i)}
		second.insert(e)
	}
	if treeDepth(first.root) != treeDepth(second.root) {
		t.Fatal("rebuilt trees diverged")
	}
	a, b := inOrderEntries(first.root, nil), inOrderEntries(second.root, nil)
	if len(a) != len(b) {
		t.Fatal("rebuilt trees differ in size")
	}
	for i := range a {
		if a[i] != b[i] {
			t.Fatalf("rebuilt tree order differs at %d", i)
		}
	}
}

func TestTreapStaysBalancedUnderSkewedHistory(t *testing.T) {
	tr := &keyTree{}
	const n = 10_000
	for i := 0; i < n; i++ {
		tr.insert(keyEntry{EventTime: int64(i), RecordID: fmt.Sprintf("id-%05d", i)})
	}
	assertBSTAndHeap(t, tr.root)
	depth := treeDepth(tr.root)
	// A deterministic, well-spread priority function must keep the treap near
	// the expected O(log n) height instead of degenerating into a chain.
	if depth > 100 {
		t.Fatalf("treap depth %d for %d entries looks unbalanced", depth, n)
	}
	if tr.len() != n {
		t.Fatalf("size %d want %d", tr.len(), n)
	}
}

func TestKeyIndexRangeIsOrderIndependent(t *testing.T) {
	entries := make([]keyEntry, 0, 100)
	for i := 0; i < 100; i++ {
		entries = append(entries, keyEntry{EventTime: int64(i * 3), RecordID: fmt.Sprintf("id-%03d", i)})
	}
	rng := rand.New(rand.NewSource(1234))
	rng.Shuffle(len(entries), func(i, j int) { entries[i], entries[j] = entries[j], entries[i] })
	ki := newKeyIndex()
	for _, e := range entries {
		ki.insert("hot", e)
	}
	got := ki.rangeEntries("hot", 100, 200, true, false, nil)
	for i := 1; i < len(got); i++ {
		if !got[i-1].less(got[i]) {
			t.Fatalf("range output not sorted at %d", i)
		}
	}
	if len(got) != 33 { // 102, 105, ..., 198 -> times strictly below 200
		t.Fatalf("got %d range entries want 33", len(got))
	}
	if ki.rangeEntries("missing", 0, 1, true, true, nil) != nil {
		t.Fatal("unknown key should report no entries")
	}
}
