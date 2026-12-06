package ingest

import (
	"sync"

	"peggedstream/domain"
)

type JournalEntry struct {
	Offset   uint64        `json:"offset"`
	Decision Decision      `json:"decision"`
	Record   domain.Record `json:"record"`
}

// PairJournalEntry is the audit record for one atomic paired transaction:
// a single pair identity bound to exactly two facts.
type PairJournalEntry struct {
	Offset   uint64        `json:"offset"`
	Decision PairDecision  `json:"decision"`
	Left     domain.Record `json:"left"`
	Right    domain.Record `json:"right"`
}

type Journal struct {
	mu      sync.RWMutex
	entries []JournalEntry
	pairs   []PairJournalEntry
}

func (j *Journal) Append(decision Decision) JournalEntry {
	j.mu.Lock()
	defer j.mu.Unlock()
	entry := JournalEntry{Offset: uint64(len(j.entries) + 1), Decision: decision, Record: domain.RecordFromCommand(decision.Command)}
	j.entries = append(j.entries, entry)
	return entry
}

func (j *Journal) AppendPair(decision PairDecision) PairJournalEntry {
	j.mu.Lock()
	defer j.mu.Unlock()
	entry := PairJournalEntry{
		Offset:   uint64(len(j.pairs) + 1),
		Decision: decision,
		Left:     domain.RecordFromCommand(decision.Pair.Left),
		Right:    domain.RecordFromCommand(decision.Pair.Right),
	}
	j.pairs = append(j.pairs, entry)
	return entry
}

func (j *Journal) Since(offset uint64) []JournalEntry {
	j.mu.RLock()
	defer j.mu.RUnlock()
	if offset >= uint64(len(j.entries)) {
		return nil
	}
	out := make([]JournalEntry, len(j.entries)-int(offset))
	copy(out, j.entries[offset:])
	return out
}

func (j *Journal) PairEntries() []PairJournalEntry {
	j.mu.RLock()
	defer j.mu.RUnlock()
	out := make([]PairJournalEntry, len(j.pairs))
	copy(out, j.pairs)
	return out
}

func (j *Journal) Len() uint64 {
	j.mu.RLock()
	defer j.mu.RUnlock()
	return uint64(len(j.entries))
}

func (j *Journal) PairLen() uint64 {
	j.mu.RLock()
	defer j.mu.RUnlock()
	return uint64(len(j.pairs))
}
