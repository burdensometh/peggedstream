package temporal

import (
	"encoding/binary"
	"hash/fnv"
)

// keyEntry locates the active version of one record inside the ordered
// per-key index. Entries are ordered by (event time, record id) so a window
// probe lands directly on the matching time slice instead of scanning the
// whole key history.
type keyEntry struct {
	EventTime int64
	RecordID  string
}

func (a keyEntry) less(b keyEntry) bool {
	if a.EventTime != b.EventTime {
		return a.EventTime < b.EventTime
	}
	return a.RecordID < b.RecordID
}

// cmp returns -1 when e ranks below o, 0 on equality and 1 above.
func (e keyEntry) cmp(o keyEntry) int {
	switch {
	case e.less(o):
		return -1
	case o.less(e):
		return 1
	default:
		return 0
	}
}

// keyNode is one treap node. The BST order follows keyEntry; the heap order
// follows prio, which is derived deterministically from the entry itself.
type keyNode struct {
	entry keyEntry
	prio  uint64
	left  *keyNode
	right *keyNode
}

// keyTree is a treap (randomized BST) offering O(log n) expected insert and
// remove and O(log n + k) bounded range collection, where k is the number of
// entries inside the requested slice.
//
// Priorities come from an FNV-1a hash of the entry rather than an RNG, so the
// structure is fully deterministic: rebuilding the same state after a
// checkpoint replay always yields the same tree without persisting any
// randomness. Expected balance still holds because the hash spreads the
// priorities uniformly across the key space.
type keyTree struct {
	root *keyNode
	size int
}

func entryPriority(e keyEntry) uint64 {
	h := fnv.New64a()
	var buf [8]byte
	binary.BigEndian.PutUint64(buf[:], uint64(e.EventTime))
	_, _ = h.Write(buf[:])
	_, _ = h.Write([]byte(e.RecordID))
	return h.Sum64()
}

func (t *keyTree) len() int { return t.size }

func (t *keyTree) insert(e keyEntry) {
	var added bool
	t.root, added = t.root.insert(e, entryPriority(e))
	if added {
		t.size++
	}
}

func (t *keyTree) remove(e keyEntry) {
	var removed bool
	t.root, removed = t.root.remove(e)
	if removed {
		t.size--
	}
}

func (n *keyNode) insert(e keyEntry, prio uint64) (*keyNode, bool) {
	if n == nil {
		return &keyNode{entry: e, prio: prio}, true
	}
	switch c := e.cmp(n.entry); {
	case c == 0:
		// The entry is identity-only; a duplicate insert keeps the existing
		// node (and its deterministic priority).
		return n, false
	case c < 0:
		child, added := n.left.insert(e, prio)
		n.left = child
		if n.left.prio > n.prio {
			n = n.rotateRight()
		}
		return n, added
	default:
		child, added := n.right.insert(e, prio)
		n.right = child
		if n.right.prio > n.prio {
			n = n.rotateLeft()
		}
		return n, added
	}
}

func (n *keyNode) remove(e keyEntry) (*keyNode, bool) {
	if n == nil {
		return nil, false
	}
	switch c := e.cmp(n.entry); {
	case c < 0:
		child, removed := n.left.remove(e)
		n.left = child
		return n, removed
	case c > 0:
		child, removed := n.right.remove(e)
		n.right = child
		return n, removed
	}
	switch {
	case n.left == nil:
		return n.right, true
	case n.right == nil:
		return n.left, true
	case n.left.prio > n.right.prio:
		n = n.rotateRight()
		n.right, _ = n.right.remove(e)
		return n, true
	default:
		n = n.rotateLeft()
		n.left, _ = n.left.remove(e)
		return n, true
	}
}

func (n *keyNode) rotateRight() *keyNode {
	child := n.left
	n.left = child.right
	child.right = n
	return child
}

func (n *keyNode) rotateLeft() *keyNode {
	child := n.right
	n.right = child.left
	child.left = n
	return child
}

// collect appends the entries whose event time passes both window bounds, in
// (event time, record id) order. Subtrees that cannot contain an in-range
// entry are pruned, so the walk touches O(log n + k) nodes.
func (n *keyNode) collect(minTime, maxTime int64, minInclusive, maxInclusive bool, dst []keyEntry) []keyEntry {
	if n == nil {
		return dst
	}
	lowOK := n.entry.EventTime > minTime || (minInclusive && n.entry.EventTime == minTime)
	highOK := n.entry.EventTime < maxTime || (maxInclusive && n.entry.EventTime == maxTime)
	if lowOK {
		dst = n.left.collect(minTime, maxTime, minInclusive, maxInclusive, dst)
	}
	if lowOK && highOK {
		dst = append(dst, n.entry)
	}
	if highOK {
		dst = n.right.collect(minTime, maxTime, minInclusive, maxInclusive, dst)
	}
	return dst
}

// keyIndex holds one ordered tree per join key for a single side. Only the
// active, non-deleted version of a record is present, keeping a window probe
// proportional to the matched time slice rather than the key's full history.
type keyIndex struct {
	trees map[string]*keyTree
}

func newKeyIndex() *keyIndex {
	return &keyIndex{trees: map[string]*keyTree{}}
}

func (ki *keyIndex) treeFor(key string) *keyTree {
	tr := ki.trees[key]
	if tr == nil {
		tr = &keyTree{}
		ki.trees[key] = tr
	}
	return tr
}

func (ki *keyIndex) insert(key string, e keyEntry) {
	ki.treeFor(key).insert(e)
}

func (ki *keyIndex) remove(key string, e keyEntry) {
	tr := ki.trees[key]
	if tr == nil {
		return
	}
	tr.remove(e)
	if tr.len() == 0 {
		delete(ki.trees, key)
	}
}

// rangeEntries returns the ordered active entries for key inside the window
// bounds. Entries with equal event time remain ordered by record id, matching
// the historical full-scan candidate ordering.
func (ki *keyIndex) rangeEntries(key string, minTime, maxTime int64, minInclusive, maxInclusive bool, dst []keyEntry) []keyEntry {
	tr := ki.trees[key]
	if tr == nil {
		return dst
	}
	return tr.root.collect(minTime, maxTime, minInclusive, maxInclusive, dst)
}
