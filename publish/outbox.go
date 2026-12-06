package publish

import (
	"errors"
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
	Batches   []Batch             `json:"batches"`
	Consumers map[string]Consumer `json:"consumers"`
}

type Outbox struct {
	mu        sync.RWMutex
	store     Store
	batches   []Batch
	consumers map[string]Consumer
}

func Open(store Store) (*Outbox, error) {
	if store == nil {
		return nil, errors.New("outbox store is required")
	}
	batches, err := store.Load()
	if err != nil {
		return nil, err
	}
	for i, batch := range batches {
		if batch.ID != uint64(i+1) {
			return nil, errors.New("outbox batch ids are not contiguous")
		}
	}
	return &Outbox{store: store, batches: batches, consumers: map[string]Consumer{}}, nil
}

func (o *Outbox) Commit(events []domain.Output, now int64) (Batch, error) {
	if len(events) == 0 {
		return Batch{}, nil
	}
	o.mu.Lock()
	defer o.mu.Unlock()
	batch := Batch{ID: uint64(len(o.batches) + 1), CreatedAt: now, Events: append([]domain.Output(nil), events...)}
	if err := o.store.Append(batch); err != nil {
		return Batch{}, err
	}
	o.batches = append(o.batches, batch)
	return cloneBatch(batch), nil
}

func (o *Outbox) OpenConsumer(name string) Consumer {
	o.mu.Lock()
	defer o.mu.Unlock()
	c := o.consumers[name]
	c.Name = name
	c.Generation++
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
	if batchID > uint64(len(o.batches)) {
		return errors.New("consumer cannot acknowledge an unknown batch")
	}
	c.AckBatch = batchID
	o.consumers[name] = c
	return nil
}

func (o *Outbox) Snapshot() Snapshot {
	o.mu.RLock()
	defer o.mu.RUnlock()
	s := Snapshot{Batches: make([]Batch, len(o.batches)), Consumers: map[string]Consumer{}}
	for i, b := range o.batches {
		s.Batches[i] = cloneBatch(b)
	}
	for k, c := range o.consumers {
		s.Consumers[k] = c
	}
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

func (o *Outbox) ContainsOutput(id string) bool {
	o.mu.RLock()
	defer o.mu.RUnlock()
	for _, batch := range o.batches {
		for _, event := range batch.Events {
			if event.ID == id {
				return true
			}
		}
	}
	return false
}

// DurableHighWatermark returns the highest batch ID that has been persisted to
// the outbox store. A truncation gate must not advance past it.
func (o *Outbox) DurableHighWatermark() uint64 {
	o.mu.RLock()
	defer o.mu.RUnlock()
	return uint64(len(o.batches))
}

// DurableOutputIDs returns the identity of every persisted output, in a stable
// sorted order, for checkpoint boundary proofs.
func (o *Outbox) DurableOutputIDs() []string {
	o.mu.RLock()
	defer o.mu.RUnlock()
	seen := map[string]struct{}{}
	for _, batch := range o.batches {
		for _, event := range batch.Events {
			seen[event.ID] = struct{}{}
		}
	}
	out := make([]string, 0, len(seen))
	for id := range seen {
		out = append(out, id)
	}
	sort.Strings(out)
	return out
}
