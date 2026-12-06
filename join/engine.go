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
	previous, err := e.index.Put(record)
	if err != nil {
		return nil, err
	}
	// Retractions must always precede replacements so a single output
	// batch consistently withdraws the prior view before publishing the
	// new one. An amendment may re-key the record; every active output
	// tied to the superseded version (old-key matches and old-key
	// unmatched rows) is withdrawn here.
	var retractions []domain.Output
	var replacements []domain.Output
	if previous != nil {
		prior := domain.Ref(*previous)
		retracted, orphans := e.retractForLocked(prior, "input-version-superseded", now)
		retractions = append(retractions, retracted...)
		delete(e.pending, prior.String())
		e.pendOrphansLocked(orphans)
	}
	if record.Deleted {
		return retractions, nil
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
			delete(e.pending, leftRef.String())
			delete(e.pending, rightRef.String())
			matched++
			continue
		}
		// A record that was earlier sealed unmatched is pulled back into
		// the active match set; the stale outer-join row must be
		// retracted in this same batch.
		retractions = append(retractions, e.retractUnmatchedLocked(leftRef, "match-supersedes-unmatched", now)...)
		retractions = append(retractions, e.retractUnmatchedLocked(rightRef, "match-supersedes-unmatched", now)...)
		output := domain.Output{ID: id, Kind: domain.MatchOutput, Left: &leftRef, Right: &rightRef, Cause: "bounded-window-match", CreatedAt: now}
		e.addActiveLocked(output)
		delete(e.pending, leftRef.String())
		delete(e.pending, rightRef.String())
		replacements = append(replacements, output)
		matched++
	}
	if matched == 0 {
		e.pending[domain.Ref(record).String()] = record
	}
	return append(retractions, replacements...), nil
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

func (e *Engine) retractForLocked(ref domain.RecordRef, cause string, now int64) ([]domain.Output, []domain.RecordRef) {
	ids := e.byRecord[ref.String()]
	ordered := make([]string, 0, len(ids))
	for id := range ids {
		ordered = append(ordered, id)
	}
	sort.Strings(ordered)
	outputs := make([]domain.Output, 0, len(ordered))
	var orphans []domain.RecordRef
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
		// Any counterpart that just lost its final active output becomes
		// unmatched again and must stay eligible for the outer frontier.
		// Only counterparts are considered; the superseded record itself
		// is re-evaluated by the caller under its new key.
		for _, peer := range []*domain.RecordRef{old.Left, old.Right} {
			if peer == nil || peer.String() == ref.String() {
				continue
			}
			orphans = append(orphans, *peer)
		}
	}
	return outputs, orphans
}

// pendOrphansLocked returns active, non-deleted records to the unmatched
// set after their last match was withdrawn. Their current (possibly
// re-keyed) identity is taken from the temporal index, so a stale key can
// never be used to seal or re-match the record. A peer that is itself
// currently matched (for example after its own amendment) is left alone.
func (e *Engine) pendOrphansLocked(refs []domain.RecordRef) {
	for _, ref := range refs {
		active, ok := e.index.Active(ref.ID)
		if !ok || active.Deleted {
			continue
		}
		current := domain.Ref(active)
		if len(e.byRecord[current.String()]) != 0 {
			continue
		}
		if _, exists := e.pending[current.String()]; exists {
			continue
		}
		e.pending[current.String()] = active
	}
}

// retractUnmatchedLocked withdraws an active outer-join row for a record
// that has just acquired a real match. The unmatched row and its
// replacement match are emitted in the same output batch.
func (e *Engine) retractUnmatchedLocked(ref domain.RecordRef, cause string, now int64) []domain.Output {
	ids := e.byRecord[ref.String()]
	ordered := make([]string, 0, len(ids))
	for id := range ids {
		ordered = append(ordered, id)
	}
	sort.Strings(ordered)
	var outputs []domain.Output
	for _, id := range ordered {
		old, ok := e.activeOutputs[id]
		if !ok || old.Kind != domain.UnmatchedOutput {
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
