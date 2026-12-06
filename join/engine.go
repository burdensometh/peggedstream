package join

import (
	"errors"
	"sort"
	"sync"

	"peggedstream/domain"
	"peggedstream/frontier"
	"peggedstream/temporal"
)

type Snapshot struct {
	ActiveOutputs map[string]domain.Output `json:"active_outputs"`
	ByRecord      map[string][]string      `json:"by_record"`
	Pending       map[string]domain.Record `json:"pending"`
	Retractions   map[string]domain.Output `json:"retractions"`
}

type Engine struct {
	mu            sync.Mutex
	window        domain.Window
	contract      string
	index         *temporal.Index
	frontiers     *frontier.Tracker
	activeOutputs map[string]domain.Output
	byRecord      map[string]map[string]struct{}
	pending       map[string]domain.Record
	retractions   map[string]domain.Output
}

func New(window domain.Window, contract string, index *temporal.Index, frontiers *frontier.Tracker) (*Engine, error) {
	if err := window.Validate(); err != nil {
		return nil, err
	}
	if contract == "" || index == nil || frontiers == nil {
		return nil, errors.New("join contract, index, and frontier tracker are required")
	}
	return &Engine{
		window: window, contract: contract, index: index, frontiers: frontiers,
		activeOutputs: map[string]domain.Output{}, byRecord: map[string]map[string]struct{}{},
		pending: map[string]domain.Record{}, retractions: map[string]domain.Output{},
	}, nil
}

func (e *Engine) Apply(record domain.Record, now int64) ([]domain.Output, error) {
	e.mu.Lock()
	defer e.mu.Unlock()
	return e.applyLocked(record, now)
}

// ApplyMany applies several records as one engine transition: the lock is
// held across all records so concurrent readers never observe a half-applied
// paired transaction. The returned outputs are the concatenation of the
// incremental outputs of each record, in application order.
func (e *Engine) ApplyMany(records []domain.Record, now int64) ([]domain.Output, error) {
	e.mu.Lock()
	defer e.mu.Unlock()
	var outputs []domain.Output
	for _, record := range records {
		part, err := e.applyLocked(record, now)
		if err != nil {
			return outputs, err
		}
		outputs = append(outputs, part...)
	}
	return outputs, nil
}

func (e *Engine) applyLocked(record domain.Record, now int64) ([]domain.Output, error) {
	previous, err := e.index.Put(record)
	if err != nil {
		return nil, err
	}
	var outputs []domain.Output
	if previous != nil {
		outputs = append(outputs, e.retractForLocked(domain.Ref(*previous), "input-version-superseded", now)...)
		delete(e.pending, domain.Ref(*previous).String())
	}
	if record.Deleted {
		return outputs, nil
	}
	minTime, maxTime, minInclusive, maxInclusive := e.window.OppositeRange(record.EventTime, record.ID.Side)
	candidates := e.index.Candidates(record.ID.Side.Opposite(), record.Key, minTime, maxTime, minInclusive, maxInclusive)
	matched := 0
	for _, candidate := range candidates {
		var left, right domain.Record
		if record.ID.Side == domain.Left {
			left, right = record, candidate
		} else {
			left, right = candidate, record
		}
		if !e.window.Contains(left.EventTime, right.EventTime) {
			continue
		}
		leftRef, rightRef := domain.Ref(left), domain.Ref(right)
		id := domain.StableOutputID(domain.MatchOutput, &leftRef, &rightRef, e.contract)
		if _, exists := e.activeOutputs[id]; exists {
			continue
		}
		output := domain.Output{ID: id, Kind: domain.MatchOutput, Left: &leftRef, Right: &rightRef, Cause: "bounded-window-match", CreatedAt: now}
		e.addActiveLocked(output)
		delete(e.pending, leftRef.String())
		delete(e.pending, rightRef.String())
		outputs = append(outputs, output)
		matched++
	}
	if matched == 0 {
		e.pending[domain.Ref(record).String()] = record
	}
	return outputs, nil
}

func (e *Engine) SealEligible(now int64) []domain.Output {
	e.mu.Lock()
	defer e.mu.Unlock()
	leftFrontier, haveLeft := e.frontiers.Global(domain.Left, now)
	rightFrontier, haveRight := e.frontiers.Global(domain.Right, now)
	keys := make([]string, 0, len(e.pending))
	for key := range e.pending {
		keys = append(keys, key)
	}
	sort.Strings(keys)
	var outputs []domain.Output
	for _, key := range keys {
		record := e.pending[key]
		sealed := false
		if record.ID.Side == domain.Left && haveRight {
			boundary := record.EventTime + e.window.After
			sealed = rightFrontier > boundary || (!e.window.UpperInclusive && rightFrontier == boundary)
		} else if record.ID.Side == domain.Right && haveLeft {
			boundary := record.EventTime + e.window.Before
			sealed = leftFrontier > boundary || (!e.window.LowerInclusive && leftFrontier == boundary)
		}
		if !sealed {
			continue
		}
		ref := domain.Ref(record)
		var left, right *domain.RecordRef
		if record.ID.Side == domain.Left {
			left = &ref
		} else {
			right = &ref
		}
		id := domain.StableOutputID(domain.UnmatchedOutput, left, right, e.contract)
		if _, exists := e.activeOutputs[id]; !exists {
			output := domain.Output{ID: id, Kind: domain.UnmatchedOutput, Left: left, Right: right, Cause: "opposite-frontier-sealed-window", CreatedAt: now}
			e.addActiveLocked(output)
			outputs = append(outputs, output)
		}
		delete(e.pending, key)
	}
	return outputs
}

func (e *Engine) retractForLocked(ref domain.RecordRef, cause string, now int64) []domain.Output {
	ids := e.byRecord[ref.String()]
	ordered := make([]string, 0, len(ids))
	for id := range ids {
		ordered = append(ordered, id)
	}
	sort.Strings(ordered)
	outputs := make([]domain.Output, 0, len(ordered))
	for _, id := range ordered {
		old, ok := e.activeOutputs[id]
		if !ok {
			continue
		}
		retractID := domain.StableOutputID(domain.RetractOutput, old.Left, old.Right, e.contract+"/"+old.ID)
		retraction := domain.Output{ID: retractID, Kind: domain.RetractOutput, Left: old.Left, Right: old.Right, Retracts: old.ID, Cause: cause, CreatedAt: now}
		e.retractions[retractID] = retraction
		e.removeActiveLocked(old)
		outputs = append(outputs, retraction)
	}
	return outputs
}

func (e *Engine) addActiveLocked(output domain.Output) {
	e.activeOutputs[output.ID] = output
	for _, ref := range []*domain.RecordRef{output.Left, output.Right} {
		if ref == nil {
			continue
		}
		key := ref.String()
		if e.byRecord[key] == nil {
			e.byRecord[key] = map[string]struct{}{}
		}
		e.byRecord[key][output.ID] = struct{}{}
	}
}

func (e *Engine) removeActiveLocked(output domain.Output) {
	delete(e.activeOutputs, output.ID)
	for _, ref := range []*domain.RecordRef{output.Left, output.Right} {
		if ref == nil {
			continue
		}
		delete(e.byRecord[ref.String()], output.ID)
	}
}

func (e *Engine) Outputs() []domain.Output {
	e.mu.Lock()
	defer e.mu.Unlock()
	out := make([]domain.Output, 0, len(e.activeOutputs)+len(e.retractions))
	for _, value := range e.activeOutputs {
		out = append(out, value)
	}
	for _, value := range e.retractions {
		out = append(out, value)
	}
	sort.Slice(out, func(i, j int) bool { return out[i].ID < out[j].ID })
	return out
}

func (e *Engine) Snapshot() Snapshot {
	e.mu.Lock()
	defer e.mu.Unlock()
	s := Snapshot{ActiveOutputs: map[string]domain.Output{}, ByRecord: map[string][]string{}, Pending: map[string]domain.Record{}, Retractions: map[string]domain.Output{}}
	for k, v := range e.activeOutputs {
		s.ActiveOutputs[k] = v
	}
	for k, values := range e.byRecord {
		for id := range values {
			s.ByRecord[k] = append(s.ByRecord[k], id)
		}
		sort.Strings(s.ByRecord[k])
	}
	for k, v := range e.pending {
		s.Pending[k] = v
	}
	for k, v := range e.retractions {
		s.Retractions[k] = v
	}
	return s
}

func (e *Engine) Restore(snapshot Snapshot) {
	e.mu.Lock()
	defer e.mu.Unlock()
	e.activeOutputs, e.pending, e.retractions = map[string]domain.Output{}, map[string]domain.Record{}, map[string]domain.Output{}
	e.byRecord = map[string]map[string]struct{}{}
	for k, v := range snapshot.ActiveOutputs {
		e.activeOutputs[k] = v
	}
	for k, values := range snapshot.ByRecord {
		e.byRecord[k] = map[string]struct{}{}
		for _, id := range values {
			e.byRecord[k][id] = struct{}{}
		}
	}
	for k, v := range snapshot.Pending {
		e.pending[k] = v
	}
	for k, v := range snapshot.Retractions {
		e.retractions[k] = v
	}
}
