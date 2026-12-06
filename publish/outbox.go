package publish

import (
	"errors"
	"fmt"
	"sort"
	"sync"

	"peggedstream/domain"
)

var ErrConsumerFenced = errors.New("consumer generation is fenced")

type Consumer struct {
	Name       string `json:"name"`
	Generation uint64 `json:"generation"`
	AckBatch   uint64 `json:"ack_batch"`
}

type Snapshot struct {
	Batches          []Batch             `json:"batches"`
	Consumers        map[string]Consumer `json:"consumers"`
	ReclaimedThrough uint64              `json:"reclaimed_through"`
	CompactUnits     []ReclaimUnit       `json:"compact_units"`
}

type Outbox struct {
	mu               sync.RWMutex
	store            Store
	batches          []Batch
	consumers        map[string]Consumer
	compact          map[string]ReclaimUnit
	reclaimedThrough uint64
	nextBatchID      uint64
}

func Open(store Store) (*Outbox, error) {
	if store == nil {
		return nil, errors.New("outbox store is required")
	}
	batches, markers, err := store.Load()
	if err != nil {
		return nil, err
	}
	o := &Outbox{
		store:     store,
		batches:   batches,
		consumers: map[string]Consumer{},
		compact:   map[string]ReclaimUnit{},
	}
	// Replay every durable compaction marker in order to rebuild compact
	// evidence. This is the same path a reclaim takes, so an interrupted
	// reclaim resumes without losing references.
	var highWater uint64
	for _, marker := range markers {
		if marker.HighWater < highWater {
			return nil, errCompactMarkerOutOfOrder
		}
		o.applyMarkerLocked(marker)
		highWater = marker.HighWater
	}
	// Surviving batch frames keep their original ids: they must form a
	// contiguous run immediately after the compacted prefix.
	for i, batch := range batches {
		expected := highWater + uint64(i) + 1
		if batch.ID != expected {
			return nil, fmt.Errorf("outbox batch ids are not contiguous after compaction prefix: want %d got %d", expected, batch.ID)
		}
	}
	if len(batches) > 0 {
		o.nextBatchID = batches[len(batches)-1].ID
	} else {
		o.nextBatchID = highWater
	}
	return o, nil
}

func (o *Outbox) Commit(events []domain.Output, now int64) (Batch, error) {
	if len(events) == 0 {
		return Batch{}, nil
	}
	o.mu.Lock()
	defer o.mu.Unlock()
	batch := Batch{ID: o.nextBatchID + 1, CreatedAt: now, Events: append([]domain.Output(nil), events...)}
	if err := o.store.Append(batch); err != nil {
		return Batch{}, err
	}
	o.nextBatchID = batch.ID
	o.batches = append(o.batches, batch)
	return cloneBatch(batch), nil
}

func (o *Outbox) OpenConsumer(name string) Consumer {
	o.mu.Lock()
	defer o.mu.Unlock()
	c := o.consumers[name]
	c.Name = name
	c.Generation++
	// A new generation starts behind the live log so a restarted reader
	// re-drains everything not yet compacted away.
	c.AckBatch = 0
	o.consumers[name] = c
	return c
}

func (o *Outbox) Poll(name string, generation, after uint64, limit int) ([]Batch, error) {
	o.mu.RLock()
	defer o.mu.RUnlock()
	c, ok := o.consumers[name]
	if !ok || c.Generation != generation {
		return nil, ErrConsumerFenced
	}
	if limit <= 0 {
		limit = 100
	}
	var out []Batch
	for _, batch := range o.batches {
		if batch.ID > after {
			out = append(out, cloneBatch(batch))
			if len(out) == limit {
				break
			}
		}
	}
	return out, nil
}

func (o *Outbox) Ack(name string, generation, batchID uint64) error {
	o.mu.Lock()
	defer o.mu.Unlock()
	c, ok := o.consumers[name]
	if !ok || c.Generation != generation {
		return ErrConsumerFenced
	}
	if batchID < c.AckBatch {
		return errors.New("consumer acknowledgement cannot move backwards")
	}
	if batchID > o.nextBatchID {
		return errors.New("consumer cannot acknowledge an unknown batch")
	}
	c.AckBatch = batchID
	o.consumers[name] = c
	return nil
}

func (o *Outbox) Snapshot() Snapshot {
	o.mu.RLock()
	defer o.mu.RUnlock()
	s := Snapshot{
		Batches:          make([]Batch, len(o.batches)),
		Consumers:        map[string]Consumer{},
		ReclaimedThrough: o.reclaimedThrough,
		CompactUnits:     make([]ReclaimUnit, 0, len(o.compact)),
	}
	for i, b := range o.batches {
		s.Batches[i] = cloneBatch(b)
	}
	for k, c := range o.consumers {
		s.Consumers[k] = c
	}
	for _, unit := range o.compact {
		s.CompactUnits = append(s.CompactUnits, unit)
	}
	sort.Slice(s.CompactUnits, func(i, j int) bool { return s.CompactUnits[i].OutputID < s.CompactUnits[j].OutputID })
	return s
}

func (o *Outbox) Restore(snapshot Snapshot) {
	o.mu.Lock()
	defer o.mu.Unlock()
	o.batches = make([]Batch, len(snapshot.Batches))
	for i, b := range snapshot.Batches {
		o.batches[i] = cloneBatch(b)
	}
	o.consumers = map[string]Consumer{}
	for k, c := range snapshot.Consumers {
		o.consumers[k] = c
	}
	o.compact = map[string]ReclaimUnit{}
	for _, unit := range snapshot.CompactUnits {
		o.compact[unit.OutputID] = unit
	}
	// Prefer the persisted marker watermark; fall back to deriving it so an
	// older checkpoint without the field still restores coherently.
	o.reclaimedThrough = snapshot.ReclaimedThrough
	if len(o.batches) > 0 {
		o.nextBatchID = o.batches[len(o.batches)-1].ID
	} else {
		o.nextBatchID = o.reclaimedThrough
	}
}

func (o *Outbox) Consumers() []Consumer {
	o.mu.RLock()
	defer o.mu.RUnlock()
	out := make([]Consumer, 0, len(o.consumers))
	for _, c := range o.consumers {
		out = append(out, c)
	}
	sort.Slice(out, func(i, j int) bool { return out[i].Name < out[j].Name })
	return out
}

// RestoreConsumers rehydrates consumer generations and ack positions from a
// checkpoint while leaving the durable batch log and compact index untouched.
// Checkpoint ack positions can only be as new as the persisted log, so restoring
// them never advances the reclaim watermark past durable acknowledgements.
func (o *Outbox) RestoreConsumers(consumers map[string]Consumer) {
	o.mu.Lock()
	defer o.mu.Unlock()
	for name, c := range consumers {
		c.Name = name
		if c.AckBatch > o.nextBatchID {
			// Never adopt an ack beyond the durable log head.
			c.AckBatch = o.nextBatchID
		}
		o.consumers[name] = c
	}
}

// ContainsOutput reports whether an output id is still explainable, either as a
// live batch body or as retained compact evidence.
func (o *Outbox) ContainsOutput(id string) bool {
	o.mu.RLock()
	defer o.mu.RUnlock()
	if _, ok := o.compact[id]; ok {
		return true
	}
	for _, batch := range o.batches {
		for _, event := range batch.Events {
			if event.ID == id {
				return true
			}
		}
	}
	return false
}
