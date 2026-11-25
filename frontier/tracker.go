package frontier

import (
	"errors"
	"fmt"
	"math"
	"sort"
	"sync"

	"peggedstream/domain"
)

var (
	ErrUnknownPartition = errors.New("unknown frontier partition")
	ErrFrontierRetreat  = errors.New("frontier cannot move backwards within a generation")
	ErrStaleGeneration  = errors.New("stale partition generation")
)

type Partition struct {
	Side       domain.Side `json:"side"`
	Source     string      `json:"source"`
	Name       string      `json:"name"`
	Generation uint64      `json:"generation"`
	Position   int64       `json:"position"`
	IdleEpoch  uint64      `json:"idle_epoch"`
	IdleUntil  int64       `json:"idle_until"`
	Retired    bool        `json:"retired"`
}

func (p Partition) Key() string { return string(p.Side) + "/" + p.Source + "/" + p.Name }

type Snapshot struct {
	Partitions map[string]Partition `json:"partitions"`
}

type Tracker struct {
	mu         sync.RWMutex
	partitions map[string]Partition
}

func NewTracker() *Tracker { return &Tracker{partitions: map[string]Partition{}} }

func (t *Tracker) Register(side domain.Side, source, name string, generation uint64, initial int64) error {
	if !side.Valid() || source == "" || name == "" || generation == 0 {
		return errors.New("valid side, source, partition, and generation are required")
	}
	p := Partition{Side: side, Source: source, Name: name, Generation: generation, Position: initial}
	key := p.Key()
	t.mu.Lock()
	defer t.mu.Unlock()
	if old, ok := t.partitions[key]; ok && generation <= old.Generation {
		return ErrStaleGeneration
	}
	t.partitions[key] = p
	return nil
}

func (t *Tracker) Advance(side domain.Side, source, name string, generation uint64, position int64) error {
	key := Partition{Side: side, Source: source, Name: name}.Key()
	t.mu.Lock()
	defer t.mu.Unlock()
	p, ok := t.partitions[key]
	if !ok {
		return ErrUnknownPartition
	}
	if p.Generation != generation {
		return ErrStaleGeneration
	}
	if position < p.Position {
		return fmt.Errorf("%w: have %d got %d", ErrFrontierRetreat, p.Position, position)
	}
	p.Position = position
	p.IdleUntil = 0
	p.Retired = false
	t.partitions[key] = p
	return nil
}

func (t *Tracker) MarkIdle(side domain.Side, source, name string, generation, idleEpoch uint64, until int64) error {
	key := Partition{Side: side, Source: source, Name: name}.Key()
	t.mu.Lock()
	defer t.mu.Unlock()
	p, ok := t.partitions[key]
	if !ok {
		return ErrUnknownPartition
	}
	if p.Generation != generation {
		return ErrStaleGeneration
	}
	if idleEpoch <= p.IdleEpoch {
		return errors.New("idle epoch must increase")
	}
	p.IdleEpoch, p.IdleUntil = idleEpoch, until
	t.partitions[key] = p
	return nil
}

func (t *Tracker) Retire(side domain.Side, source, name string, generation uint64) error {
	key := Partition{Side: side, Source: source, Name: name}.Key()
	t.mu.Lock()
	defer t.mu.Unlock()
	p, ok := t.partitions[key]
	if !ok {
		return ErrUnknownPartition
	}
	if p.Generation != generation {
		return ErrStaleGeneration
	}
	p.Retired = true
	t.partitions[key] = p
	return nil
}

func (t *Tracker) Global(side domain.Side, now int64) (int64, bool) {
	t.mu.RLock()
	defer t.mu.RUnlock()
	value := int64(math.MaxInt64)
	found := false
	for _, p := range t.partitions {
		if p.Side != side || p.Retired || (p.IdleUntil > now && p.IdleUntil != 0) {
			continue
		}
		found = true
		if p.Position < value {
			value = p.Position
		}
	}
	return value, found
}

func (t *Tracker) List() []Partition {
	t.mu.RLock()
	defer t.mu.RUnlock()
	out := make([]Partition, 0, len(t.partitions))
	for _, p := range t.partitions {
		out = append(out, p)
	}
	sort.Slice(out, func(i, j int) bool { return out[i].Key() < out[j].Key() })
	return out
}

func (t *Tracker) Snapshot() Snapshot {
	t.mu.RLock()
	defer t.mu.RUnlock()
	parts := make(map[string]Partition, len(t.partitions))
	for k, v := range t.partitions {
		parts[k] = v
	}
	return Snapshot{Partitions: parts}
}

func Restore(snapshot Snapshot) *Tracker {
	t := NewTracker()
	for k, v := range snapshot.Partitions {
		t.partitions[k] = v
	}
	return t
}
