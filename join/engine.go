package join

import (
	"errors"
	"fmt"
	"sort"
	"sync"

	"peggedstream/domain"
	"peggedstream/frontier"
	"peggedstream/temporal"
)

var ErrWindowHistoryUnavailable = errors.New("window change requires history that is no longer available")

type Snapshot struct {
	ActiveOutputs map[string]domain.Output `json:"active_outputs"`
	ByRecord      map[string][]string      `json:"by_record"`
	Pending       map[string]domain.Record `json:"pending"`
	Retractions   map[string]domain.Output `json:"retractions"`
	Window        *domain.Window           `json:"window,omitempty"`
	WindowSeq     uint64                   `json:"window_seq"`
}

type Engine struct {
	mu            sync.Mutex
	window        domain.Window
	windowSeq     uint64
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
	return e.sealEligibleLocked(now)
}

func (e *Engine) sealEligibleLocked(now int64) []domain.Output {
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

// Window returns the join window currently in effect.
func (e *Engine) Window() domain.Window {
	e.mu.Lock()
	defer e.mu.Unlock()
	return e.window
}

// CheckWindow validates a pending window change without mutating any state.
// It rejects the switch when the new window would match a frontier-sealed
// record against live history: that history was finalized under the old
// rules and is no longer available for reinterpretation.
func (e *Engine) CheckWindow(w domain.Window) error {
	e.mu.Lock()
	defer e.mu.Unlock()
	if err := w.Validate(); err != nil {
		return err
	}
	return e.checkWindowLocked(w)
}

func (e *Engine) checkWindowLocked(w domain.Window) error {
	for _, id := range e.sortedActiveIDsLocked() {
		output := e.activeOutputs[id]
		if output.Kind != domain.UnmatchedOutput {
			continue
		}
		ref := output.Left
		if ref == nil {
			ref = output.Right
		}
		if ref == nil {
			continue
		}
		record, ok := e.index.Version(*ref)
		if !ok || record.Deleted {
			continue
		}
		minTime, maxTime, minInclusive, maxInclusive := w.OppositeRange(record.EventTime, record.ID.Side)
		for _, candidate := range e.index.Candidates(record.ID.Side.Opposite(), record.Key, minTime, maxTime, minInclusive, maxInclusive) {
			left, right := record, candidate
			if record.ID.Side == domain.Right {
				left, right = candidate, record
			}
			if !w.Contains(left.EventTime, right.EventTime) {
				continue
			}
			leftRef, rightRef := domain.Ref(left), domain.Ref(right)
			matchID := domain.StableOutputID(domain.MatchOutput, &leftRef, &rightRef, e.contract)
			if _, exists := e.activeOutputs[matchID]; !exists {
				return fmt.Errorf("%w: sealed record %s would match %s", ErrWindowHistoryUnavailable, ref.String(), domain.Ref(candidate).String())
			}
		}
	}
	return nil
}

// ChangeWindow atomically moves every unsealed record to the new window.
// Sealed (frontier-closed unmatched) results keep their old-rule
// interpretation. Tentative matches the new window invalidates are retracted
// and replacements are re-matched, all in the returned output slice so the
// caller can commit them as one batch. The engine state is unchanged when an
// error is returned.
func (e *Engine) ChangeWindow(w domain.Window, now int64) ([]domain.Output, error) {
	e.mu.Lock()
	defer e.mu.Unlock()
	if err := w.Validate(); err != nil {
		return nil, err
	}
	if err := e.checkWindowLocked(w); err != nil {
		return nil, err
	}
	e.windowSeq++
	e.window = w
	var outputs []domain.Output
	freed := map[string]domain.Record{}
	for _, id := range e.sortedActiveIDsLocked() {
		output := e.activeOutputs[id]
		if output.Kind != domain.MatchOutput || output.Left == nil || output.Right == nil {
			continue
		}
		left, lok := e.index.Version(*output.Left)
		right, rok := e.index.Version(*output.Right)
		if lok && rok && !left.Deleted && !right.Deleted && w.Contains(left.EventTime, right.EventTime) {
			continue
		}
		retractID := domain.StableOutputID(domain.RetractOutput, output.Left, output.Right, fmt.Sprintf("%s/%s/window-%d", e.contract, output.ID, e.windowSeq))
		retraction := domain.Output{ID: retractID, Kind: domain.RetractOutput, Left: output.Left, Right: output.Right, Retracts: output.ID, Cause: "window-rules-changed", CreatedAt: now}
		e.retractions[retractID] = retraction
		e.removeActiveLocked(output)
		outputs = append(outputs, retraction)
		if lok && !left.Deleted {
			freed[domain.Ref(left).String()] = left
		}
		if rok && !right.Deleted {
			freed[domain.Ref(right).String()] = right
		}
	}
	for _, record := range e.index.AllActive() {
		if record.ID.Side != domain.Left || record.Deleted {
			continue
		}
		minTime, maxTime, minInclusive, maxInclusive := w.OppositeRange(record.EventTime, domain.Left)
		for _, candidate := range e.index.Candidates(domain.Right, record.Key, minTime, maxTime, minInclusive, maxInclusive) {
			if !w.Contains(record.EventTime, candidate.EventTime) {
				continue
			}
			leftRef, rightRef := domain.Ref(record), domain.Ref(candidate)
			id := domain.StableOutputID(domain.MatchOutput, &leftRef, &rightRef, e.contract)
			if _, exists := e.activeOutputs[id]; exists {
				continue
			}
			output := domain.Output{ID: id, Kind: domain.MatchOutput, Left: &leftRef, Right: &rightRef, Cause: "window-change-rematch", CreatedAt: now}
			e.addActiveLocked(output)
			delete(e.pending, leftRef.String())
			delete(e.pending, rightRef.String())
			outputs = append(outputs, output)
		}
	}
	for refString, record := range freed {
		if e.hasActiveKindLocked(refString, domain.MatchOutput) || e.hasActiveKindLocked(refString, domain.UnmatchedOutput) {
			continue
		}
		e.pending[refString] = record
	}
	outputs = append(outputs, e.sealEligibleLocked(now)...)
	return outputs, nil
}

func (e *Engine) hasActiveKindLocked(refString string, kind domain.OutputKind) bool {
	for id := range e.byRecord[refString] {
		if output, ok := e.activeOutputs[id]; ok && output.Kind == kind {
			return true
		}
	}
	return false
}

func (e *Engine) sortedActiveIDsLocked() []string {
	ids := make([]string, 0, len(e.activeOutputs))
	for id := range e.activeOutputs {
		ids = append(ids, id)
	}
	sort.Strings(ids)
	return ids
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
	window := e.window
	s.Window = &window
	s.WindowSeq = e.windowSeq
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
	if snapshot.Window != nil {
		e.window = *snapshot.Window
	}
	e.windowSeq = snapshot.WindowSeq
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
