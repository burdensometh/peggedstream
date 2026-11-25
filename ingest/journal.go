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

type Journal struct {
	mu      sync.RWMutex
	entries []JournalEntry
}

func (j *Journal) Append(decision Decision) JournalEntry {
	j.mu.Lock()
	defer j.mu.Unlock()
	entry := JournalEntry{Offset: uint64(len(j.entries) + 1), Decision: decision, Record: domain.RecordFromCommand(decision.Command)}
	j.entries = append(j.entries, entry)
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

func (j *Journal) Len() uint64 {
	j.mu.RLock()
	defer j.mu.RUnlock()
	return uint64(len(j.entries))
}
