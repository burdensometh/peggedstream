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
	ActiveOutputs map[string]domain.Output    `json:"active_outputs"`
	ByRecord      map[string][]string         `json:"by_record"`
	Pending       map[string]domain.Record    `json:"pending"`
	Retractions   map[string]domain.Output    `json:"retractions"`
	Chosen        map[string]domain.RecordRef `json:"chosen,omitempty"`
}

type Engine struct {
	mu            sync.Mutex
	window        domain.Window
	mode          domain.JoinMode
	contract      string
	index         *temporal.Index
	frontiers     *frontier.Tracker
	activeOutputs map[string]domain.Output
	byRecord      map[string]map[string]struct{}
	pending       map[string]domain.Record
	retractions   map[string]domain.Output
	// chosen records the as-of right selection currently published for each
	// left record reference. It is the authoritative state used to reconcile
	// amendments and deletes; the active outputs are derived from it.
	chosen map[string]domain.RecordRef
}

func New(window domain.Window, mode domain.JoinMode, contract string, index *temporal.Index, frontiers *frontier.Tracker) (*Engine, error) {
	if err := window.Validate(); err != nil {
		return nil, err
	}
	if !mode.Valid() {
		return nil, errors.New("join mode must be windowed or as-of")
	}
	if contract == "" || index == nil || frontiers == nil {
		return nil, errors.New("join contract, index, and frontier tracker are required")
	}
	return &Engine{
		window: window, mode: mode, contract: contract, index: index, frontiers: frontiers,
		activeOutputs: map[string]domain.Output{}, byRecord: map[string]map[string]struct{}{},
		pending: map[string]domain.Record{}, retractions: map[string]domain.Output{},
		chosen: map[string]domain.RecordRef{},
	}, nil
}

func (e *Engine) Apply(record domain.Record, now int64) ([]domain.Output, error) {
	e.mu.Lock()
	defer e.mu.Unlock()
	previous, err := e.index.Put(record)
	if err != nil {
		return nil, err
	}
	var outputs []domain.Output
	if previous != nil {
		outputs = append(outputs, e.retractForLocked(domain.Ref(*previous), "input-version-superseded", now)...)
		delete(e.pending, domain.Ref(*previous).String())
		delete(e.chosen, domain.Ref(*previous).String())
	}
	if record.Deleted {
		if e.mode == domain.JoinModeAsOf {
			switch record.ID.Side {
			case domain.Left:
				delete(e.chosen, domain.Ref(record).String())
			case domain.Right:
				outputs = append(outputs, e.reconcileLeftsLocked(record.Key, now)...)
			}
			// Rebuild orphan bookkeeping for the key: selected right versions
			// are matched, unselected ones wait for their frontier seal.
			e.syncRightPendingLocked(record.Key)
			delete(e.pending, domain.Ref(record).String())
		}
		return outputs, nil
	}
	if e.mode == domain.JoinModeAsOf {
		if record.ID.Side == domain.Left {
			retractions, matches := e.reconcileLeftRefLocked(domain.Ref(record), now)
			outputs = append(outputs, retractions...)
			outputs = append(outputs, matches...)
		} else {
			outputs = append(outputs, e.reconcileLeftsLocked(record.Key, now)...)
			// A right that no longer backs any left selection (because a
			// nearer right arrived) must remain eligible for an unmatched seal.
			e.syncRightPendingLocked(record.Key)
		}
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
		ref := domain.Ref(record)
		if e.mode == domain.JoinModeAsOf {
			// A record that is currently selected is never unmatched; a left
			// record that still holds a selection is likewise not an orphan.
			if e.rightChosen(ref) {
				delete(e.pending, key)
				continue
			}
			if _, selected := e.chosen[key]; selected {
				delete(e.pending, key)
				continue
			}
		}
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

// reconcileLeftsLocked re-evaluates the as-of selection for every left record
// sharing key. It is used when a right record appears or changes, because that
// can change which right version is nearest for multiple left records.
func (e *Engine) reconcileLeftsLocked(key string, now int64) []domain.Output {
	lefts := e.index.ActiveByKey(domain.Left, key)
	var retractions, matches []domain.Output
	for _, left := range lefts {
		r, m := e.reconcileLeftRefLocked(domain.Ref(left), now)
		retractions = append(retractions, r...)
		matches = append(matches, m...)
	}
	// Retractions must precede replacements within a durable batch.
	return append(retractions, matches...)
}

// reconcileLeftRefLocked ensures the left record's published match is exactly
// the current as-of nearest right version. A stale selection is retracted, the
// new nearest is matched, and a left record with no nearest right is left
// pending so the frontier can later seal it as unmatched. Retractions and
// replacements are reported separately so a caller can order them.
func (e *Engine) reconcileLeftRefLocked(left domain.RecordRef, now int64) ([]domain.Output, []domain.Output) {
	leftRecord, ok := e.index.Version(left)
	if !ok {
		return nil, nil
	}
	if leftRecord.Deleted {
		delete(e.chosen, left.String())
		delete(e.pending, left.String())
		return nil, nil
	}
	var retractions, matches []domain.Output
	nearest, found := e.nearestRightLocked(leftRecord)
	if current, ok := e.chosen[left.String()]; ok {
		if found && current == domain.Ref(nearest) {
			// The correct selection is already published.
			delete(e.pending, left.String())
			return nil, nil
		}
		oldLeft, oldRight := left, current
		oldID := domain.StableOutputID(domain.MatchOutput, &oldLeft, &oldRight, e.contract)
		if old, active := e.activeOutputs[oldID]; active {
			retractions = append(retractions, e.retractOutputLocked(old, "as-of-selection-superseded", now))
		}
		delete(e.chosen, left.String())
	}
	if !found {
		e.pending[left.String()] = leftRecord
		return retractions, nil
	}
	rightRef := domain.Ref(nearest)
	leftRef := left
	id := domain.StableOutputID(domain.MatchOutput, &leftRef, &rightRef, e.contract)
	delete(e.pending, left.String())
	if _, exists := e.activeOutputs[id]; !exists {
		output := domain.Output{ID: id, Kind: domain.MatchOutput, Left: &leftRef, Right: &rightRef, Cause: "as-of-nearest-match", CreatedAt: now}
		e.addActiveLocked(output)
		matches = append(matches, output)
	}
	e.chosen[left.String()] = rightRef
	return retractions, matches
}

// nearestRightLocked returns the newest active right version on the left
// record's key whose event time is not later than the left record and lies
// inside the join window. Ties on event time are broken by the greatest active
// version and then the greatest input identity, giving a stable selection
// independent of arrival order.
func (e *Engine) nearestRightLocked(left domain.Record) (domain.Record, bool) {
	var best domain.Record
	found := false
	for _, right := range e.index.ActiveByKey(domain.Right, left.Key) {
		if right.EventTime > left.EventTime || !e.window.Contains(left.EventTime, right.EventTime) {
			continue
		}
		if !found || newestWins(right, best) {
			best = right
			found = true
		}
	}
	return best, found
}

// newestWins reports whether a should replace b for as-of selection.
func newestWins(a, b domain.Record) bool {
	if a.EventTime != b.EventTime {
		return a.EventTime > b.EventTime
	}
	if a.Version != b.Version {
		return a.Version > b.Version
	}
	return a.ID.String() > b.ID.String()
}

// syncRightPendingLocked keeps the unmatched seal bookkeeping accurate for the
// active right versions on the given key. A right version still backing at
// least one left selection is matched; any other right waits as pending until
// its window is proven closed.
func (e *Engine) syncRightPendingLocked(key string) {
	for _, right := range e.index.ActiveByKey(domain.Right, key) {
		ref := domain.Ref(right)
		if e.rightChosen(ref) {
			delete(e.pending, ref.String())
			continue
		}
		e.pending[ref.String()] = right
	}
}

func (e *Engine) rightChosen(ref domain.RecordRef) bool {
	for _, chosen := range e.chosen {
		if chosen == ref {
			return true
		}
	}
	return false
}

func (e *Engine) retractOutputLocked(old domain.Output, cause string, now int64) domain.Output {
	retractID := domain.StableOutputID(domain.RetractOutput, old.Left, old.Right, e.contract+"/"+old.ID)
	retraction := domain.Output{ID: retractID, Kind: domain.RetractOutput, Left: old.Left, Right: old.Right, Retracts: old.ID, Cause: cause, CreatedAt: now}
	e.retractions[retractID] = retraction
	e.removeActiveLocked(old)
	return retraction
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
	s := Snapshot{ActiveOutputs: map[string]domain.Output{}, ByRecord: map[string][]string{}, Pending: map[string]domain.Record{}, Retractions: map[string]domain.Output{}, Chosen: map[string]domain.RecordRef{}}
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
	for k, v := range e.chosen {
		s.Chosen[k] = v
	}
	return s
}

func (e *Engine) Restore(snapshot Snapshot) {
	e.mu.Lock()
	defer e.mu.Unlock()
	e.activeOutputs, e.pending, e.retractions = map[string]domain.Output{}, map[string]domain.Record{}, map[string]domain.Output{}
	e.chosen = map[string]domain.RecordRef{}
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
	for k, v := range snapshot.Chosen {
		e.chosen[k] = v
	}
}
