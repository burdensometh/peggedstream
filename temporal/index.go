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
}

func NewIndex() *Index {
	return &Index{histories: map[string]recordHistory{}, byKey: map[domain.Side]map[string]map[string]struct{}{domain.Left: {}, domain.Right: {}}}
}

func (idx *Index) Put(record domain.Record) (*domain.Record, error) {
	idx.mu.Lock()
	defer idx.mu.Unlock()
	id := record.ID.String()
	history := idx.histories[id]
	var previous *domain.Record
	if len(history.Versions) > 0 {
		old := history.Versions[history.Active]
		previous = &old
		if err := checkRecordLocked(history, record); err != nil {
			return nil, err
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
	return previous, nil
}

// CheckPut performs the same admission rules as Put without mutating the
// index. Paired transactions use it to pre-flight both facts before the
// shared request is committed, so an immutable-field or version violation
// on either side rejects the whole pair with no index change.
func (idx *Index) CheckPut(record domain.Record) error {
	idx.mu.RLock()
	defer idx.mu.RUnlock()
	history := idx.histories[record.ID.String()]
	if len(history.Versions) > 0 {
		return checkRecordLocked(history, record)
	}
	if record.Version != 1 {
		return ErrVersionConflict
	}
	return nil
}

func checkRecordLocked(history recordHistory, record domain.Record) error {
	old := history.Versions[history.Active]
	if record.Version != old.Version+1 {
		return ErrVersionConflict
	}
	if old.Key != record.Key || old.EventTime != record.EventTime {
		return errors.New("record key and event_time are immutable across versions")
	}
	return nil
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

func (idx *Index) Candidates(side domain.Side, key string, minTime, maxTime int64, minInclusive, maxInclusive bool) []domain.Record {
	idx.mu.RLock()
	defer idx.mu.RUnlock()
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
