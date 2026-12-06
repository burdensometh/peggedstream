package temporal

import (
	"errors"
	"sort"
	"sync"

	"peggedstream/domain"
)

var ErrVersionConflict = errors.New("record version conflicts with temporal index")

type recordHistory struct {
	Versions []domain.Record `json:"versions"`
	Active   int             `json:"active"`
}

type IndexSnapshot struct {
	Histories map[string]recordHistory `json:"histories"`
}

type Index struct {
	mu        sync.RWMutex
	histories map[string]recordHistory
	byKey     map[domain.Side]map[string]map[string]struct{}
	// ordered tracks only active, non-deleted records by (event time, id) for
	// each side and join key. It is rebuilt from histories on restore, so the
	// on-disk snapshot format stays unchanged.
	ordered map[domain.Side]*keyIndex
}

func NewIndex() *Index {
	return &Index{
		histories: map[string]recordHistory{},
		byKey:     map[domain.Side]map[string]map[string]struct{}{domain.Left: {}, domain.Right: {}},
		ordered:   map[domain.Side]*keyIndex{domain.Left: newKeyIndex(), domain.Right: newKeyIndex()},
	}
}

func (idx *Index) Put(record domain.Record) (*domain.Record, error) {
	idx.mu.Lock()
	defer idx.mu.Unlock()
	id := record.ID.String()
	history := idx.histories[id]
	var previous *domain.Record
	entry := keyEntry{EventTime: record.EventTime, RecordID: id}
	if len(history.Versions) > 0 {
		old := history.Versions[history.Active]
		previous = &old
		if record.Version != old.Version+1 {
			return nil, ErrVersionConflict
		}
		if old.Key != record.Key || old.EventTime != record.EventTime {
			return nil, errors.New("record key and event_time are immutable across versions")
		}
		// The ordered entry is only (event time, record id), neither of which
		// changes across versions, so touch the tree solely when the live
		// status of the slot transitions. A pure payload amendment costs no
		// tree maintenance at all.
		switch {
		case !old.Deleted && record.Deleted:
			idx.ordered[record.ID.Side].remove(old.Key, entry)
		case old.Deleted && !record.Deleted:
			idx.ordered[record.ID.Side].insert(old.Key, entry)
		}
	} else if record.Version != 1 {
		return nil, ErrVersionConflict
	}
	history.Versions = append(history.Versions, cloneRecord(record))
	history.Active = len(history.Versions) - 1
	idx.histories[id] = history
	keys := idx.byKey[record.ID.Side]
	if keys[record.Key] == nil {
		keys[record.Key] = map[string]struct{}{}
	}
	keys[record.Key][id] = struct{}{}
	if len(history.Versions) == 1 && !record.Deleted {
		idx.ordered[record.ID.Side].insert(record.Key, entry)
	}
	return previous, nil
}

func (idx *Index) Active(id domain.RecordID) (domain.Record, bool) {
	idx.mu.RLock()
	defer idx.mu.RUnlock()
	history, ok := idx.histories[id.String()]
	if !ok || len(history.Versions) == 0 {
		return domain.Record{}, false
	}
	return cloneRecord(history.Versions[history.Active]), true
}

func (idx *Index) Version(ref domain.RecordRef) (domain.Record, bool) {
	idx.mu.RLock()
	defer idx.mu.RUnlock()
	history, ok := idx.histories[ref.ID.String()]
	if !ok {
		return domain.Record{}, false
	}
	for _, record := range history.Versions {
		if record.Version == ref.Version {
			return cloneRecord(record), true
		}
	}
	return domain.Record{}, false
}

// Candidates returns the active, non-deleted records of side sharing key
// whose event time falls inside the window bounds. The lookup walks only the
// matching time slice of the per-key ordered index: its cost grows with the
// window hits rather than the key's entire history. Output ordering (event
// time, then record id) and endpoint inclusivity are identical to the legacy
// full scan, so callers and stable output identities do not change.
func (idx *Index) Candidates(side domain.Side, key string, minTime, maxTime int64, minInclusive, maxInclusive bool) []domain.Record {
	idx.mu.RLock()
	defer idx.mu.RUnlock()
	entries := idx.ordered[side].rangeEntries(key, minTime, maxTime, minInclusive, maxInclusive, nil)
	out := make([]domain.Record, 0, len(entries))
	for _, entry := range entries {
		history, ok := idx.histories[entry.RecordID]
		if !ok || len(history.Versions) == 0 {
			continue
		}
		record := history.Versions[history.Active]
		// Defense in depth: the ordered index only holds live entries, but the
		// active version is always the source of truth for payload and state.
		if record.Deleted {
			continue
		}
		out = append(out, cloneRecord(record))
	}
	return out
}

func (idx *Index) AllActive() []domain.Record {
	idx.mu.RLock()
	defer idx.mu.RUnlock()
	out := make([]domain.Record, 0, len(idx.histories))
	for _, history := range idx.histories {
		record := history.Versions[history.Active]
		out = append(out, cloneRecord(record))
	}
	sort.Slice(out, func(i, j int) bool { return out[i].ID.String() < out[j].ID.String() })
	return out
}

func (idx *Index) Snapshot() IndexSnapshot {
	idx.mu.RLock()
	defer idx.mu.RUnlock()
	snapshot := IndexSnapshot{Histories: make(map[string]recordHistory, len(idx.histories))}
	for id, history := range idx.histories {
		copyHistory := recordHistory{Active: history.Active, Versions: make([]domain.Record, len(history.Versions))}
		for i, record := range history.Versions {
			copyHistory.Versions[i] = cloneRecord(record)
		}
		snapshot.Histories[id] = copyHistory
	}
	return snapshot
}

func Restore(snapshot IndexSnapshot) *Index {
	idx := NewIndex()
	for id, history := range snapshot.Histories {
		copyHistory := recordHistory{Active: history.Active, Versions: append([]domain.Record(nil), history.Versions...)}
		idx.histories[id] = copyHistory
		if len(copyHistory.Versions) == 0 {
			continue
		}
		record := copyHistory.Versions[copyHistory.Active]
		if idx.byKey[record.ID.Side][record.Key] == nil {
			idx.byKey[record.ID.Side][record.Key] = map[string]struct{}{}
		}
		idx.byKey[record.ID.Side][record.Key][id] = struct{}{}
		if !record.Deleted {
			idx.ordered[record.ID.Side].insert(record.Key, keyEntry{EventTime: record.EventTime, RecordID: id})
		}
	}
	return idx
}

func cloneRecord(record domain.Record) domain.Record {
	copy := record
	if record.Payload != nil {
		copy.Payload = make(map[string]string, len(record.Payload))
		for k, v := range record.Payload {
			copy.Payload[k] = v
		}
	}
	return copy
}
