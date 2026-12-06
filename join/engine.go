package join

import (
	"errors"
	"fmt"
	"sort"
	"sync"
	"time"

	"peggedstream/domain"
	"peggedstream/frontier"
	"peggedstream/temporal"
)

type Snapshot struct {
	ActiveOutputs map[string]domain.Output    `json:"active_outputs"`
	ByRecord      map[string][]string         `json:"by_record"`
	Pending       map[string]domain.Record    `json:"pending"`
	Retractions   map[string]domain.Output    `json:"retractions"`
	Rejections    map[string]domain.Rejection `json:"rejections,omitempty"`
}

// CauseLateGraceRevoke marks the retraction of a sealed unmatched that is
// reopened by a peer arriving inside the configured grace period.
const CauseLateGraceRevoke = "late-peer-within-grace-revokes-unmatched"

// ReasonGraceExpired re-exports the domain rejection reason for callers that
// work against the join package.
const ReasonGraceExpired = domain.ReasonGraceExpired

// Rejection is the join-package alias of the durable late-refusal record.
type Rejection = domain.Rejection

type Engine struct {
	mu            sync.Mutex
	window        domain.Window
	contract      string
	graceNanos    int64
	index         *temporal.Index
	frontiers     *frontier.Tracker
	activeOutputs map[string]domain.Output
	byRecord      map[string]map[string]struct{}
	pending       map[string]domain.Record
	retractions   map[string]domain.Output
	rejections    map[string]domain.Rejection
}

// New constructs the join engine. The grace allowance is taken from
// window.Grace (or window.GracePeriod); the optional trailing argument
// overrides it for callers that supply the value directly. The override may
// be an int/int64 nanosecond count or a time.Duration.
func New(window domain.Window, contract string, index *temporal.Index, frontiers *frontier.Tracker, graceOverride ...any) (*Engine, error) {
	if err := window.Validate(); err != nil {
		return nil, err
	}
	if contract == "" || index == nil || frontiers == nil {
		return nil, errors.New("join contract, index, and frontier tracker are required")
	}
	grace := window.GraceNanos()
	if len(graceOverride) > 0 {
		switch value := graceOverride[0].(type) {
		case int:
			grace = int64(value)
		case int64:
			grace = value
		case uint64:
			grace = int64(value)
		case time.Duration:
			grace = int64(value)
		case float64:
			grace = int64(value)
		default:
			return nil, fmt.Errorf("unsupported grace override type %T", graceOverride[0])
		}
	}
	if grace < 0 {
		return nil, errors.New("grace period must be non-negative")
	}
	return &Engine{
		window: window, contract: contract, graceNanos: grace, index: index, frontiers: frontiers,
		activeOutputs: map[string]domain.Output{}, byRecord: map[string]map[string]struct{}{},
		pending: map[string]domain.Record{}, retractions: map[string]domain.Output{},
		rejections: map[string]domain.Rejection{},
	}, nil
}

// NewWithGrace constructs an engine with an explicit processing-time grace
// allowance in clock nanoseconds, independent of the window configuration.
func NewWithGrace(window domain.Window, contract string, index *temporal.Index, frontiers *frontier.Tracker, graceNanos int64) (*Engine, error) {
	return New(window, contract, index, frontiers, graceNanos)
}

// NewWithGraceDuration constructs an engine with an explicit grace duration.
func NewWithGraceDuration(window domain.Window, contract string, index *temporal.Index, frontiers *frontier.Tracker, grace time.Duration) (*Engine, error) {
	return New(window, contract, index, frontiers, grace)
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
	incomingRef := domain.Ref(record)
	minTime, maxTime, minInclusive, maxInclusive := e.window.OppositeRange(record.EventTime, record.ID.Side)
	candidates := e.index.Candidates(record.ID.Side.Opposite(), record.Key, minTime, maxTime, minInclusive, maxInclusive)
	matched := 0
	graceBlocked := false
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
		// A match whose side is already covered by a published, sealed
		// unmatched must pass the grace boundary first.
		var sealed []domain.Output
		for _, ref := range []domain.RecordRef{leftRef, rightRef} {
			if u := e.unmatchedOutputForRefLocked(ref); u != nil {
				sealed = append(sealed, *u)
			}
		}
		expired := false
		for _, u := range sealed {
			if now > u.GraceDeadline {
				e.addRejectionLocked(u, incomingRef, now)
				expired = true
			}
		}
		if expired {
			// Beyond the grace deadline the sealed conclusion stands; the
			// real match is withheld and the refusal is queryable. No sealed
			// output is revoked for this pair.
			graceBlocked = true
			continue
		}
		var revocations []domain.Output
		for _, u := range sealed {
			revocations = append(revocations, e.retractOutputLocked(u, CauseLateGraceRevoke, now))
			if u.Left != nil {
				delete(e.pending, u.Left.String())
			}
			if u.Right != nil {
				delete(e.pending, u.Right.String())
			}
		}
		outputs = append(outputs, revocations...)
		output := domain.Output{ID: id, Kind: domain.MatchOutput, Left: &leftRef, Right: &rightRef, Cause: "bounded-window-match", CreatedAt: now}
		e.addActiveLocked(output)
		delete(e.pending, leftRef.String())
		delete(e.pending, rightRef.String())
		outputs = append(outputs, output)
		matched++
	}
	if matched == 0 && !graceBlocked {
		e.pending[incomingRef.String()] = record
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
			output := domain.Output{
				ID:            id,
				Kind:          domain.UnmatchedOutput,
				Left:          left,
				Right:         right,
				Cause:         "opposite-frontier-sealed-window",
				CreatedAt:     now,
				SealedAt:      now,
				GraceDeadline: now + e.graceNanos,
			}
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
		outputs = append(outputs, e.retractOutputLocked(old, cause, now))
	}
	return outputs
}

// retractOutputLocked records a deterministic retraction for an active output
// and removes the old output from the active set. The retraction identity is
// stable across replay and restart.
func (e *Engine) retractOutputLocked(old domain.Output, cause string, now int64) domain.Output {
	retractID := domain.StableOutputID(domain.RetractOutput, old.Left, old.Right, e.contract+"/"+old.ID)
	retraction := domain.Output{ID: retractID, Kind: domain.RetractOutput, Left: old.Left, Right: old.Right, Retracts: old.ID, Cause: cause, CreatedAt: now}
	e.retractions[retractID] = retraction
	e.removeActiveLocked(old)
	return retraction
}

// unmatchedOutputForRefLocked returns the active sealed unmatched that owns
// the given versioned record ref, if any. A sealed unmatched carries exactly
// one record ref.
func (e *Engine) unmatchedOutputForRefLocked(ref domain.RecordRef) *domain.Output {
	for id := range e.byRecord[ref.String()] {
		output, ok := e.activeOutputs[id]
		if !ok || output.Kind != domain.UnmatchedOutput {
			continue
		}
		clone := output
		return &clone
	}
	return nil
}

// addRejectionLocked records an idempotent refusal for a late attempt against
// a sealed unmatched whose grace deadline has passed.
func (e *Engine) addRejectionLocked(sealed domain.Output, late domain.RecordRef, now int64) {
	id := domain.StableRejectionID(sealed.ID, late, domain.ReasonGraceExpired)
	if _, exists := e.rejections[id]; exists {
		return
	}
	var sealedRef *domain.RecordRef
	if sealed.Left != nil {
		ref := *sealed.Left
		sealedRef = &ref
	} else if sealed.Right != nil {
		ref := *sealed.Right
		sealedRef = &ref
	}
	e.rejections[id] = domain.Rejection{
		ID:           id,
		Reason:       domain.ReasonGraceExpired,
		Message:      "late peer arrived after the sealed unmatched grace deadline; sealed conclusion retained",
		LateRef:      late,
		SealedOutput: sealed.ID,
		SealedRef:    sealedRef,
		SealedAt:     sealed.SealedAt,
		Deadline:     sealed.GraceDeadline,
		At:           now,
	}
}

// Rejections returns the recorded late-input refusals in deterministic order.
func (e *Engine) Rejections() []domain.Rejection {
	e.mu.Lock()
	defer e.mu.Unlock()
	out := make([]domain.Rejection, 0, len(e.rejections))
	for _, rejection := range e.rejections {
		out = append(out, rejection)
	}
	sort.Slice(out, func(i, j int) bool {
		if out[i].At != out[j].At {
			return out[i].At < out[j].At
		}
		return out[i].ID < out[j].ID
	})
	return out
}

// ListRejections and LateRejections are descriptive aliases of Rejections.
func (e *Engine) ListRejections() []domain.Rejection { return e.Rejections() }
func (e *Engine) LateRejections() []domain.Rejection { return e.Rejections() }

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
	s := Snapshot{ActiveOutputs: map[string]domain.Output{}, ByRecord: map[string][]string{}, Pending: map[string]domain.Record{}, Retractions: map[string]domain.Output{}, Rejections: map[string]domain.Rejection{}}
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
	for k, v := range e.rejections {
		s.Rejections[k] = v
	}
	return s
}

func (e *Engine) Restore(snapshot Snapshot) {
	e.mu.Lock()
	defer e.mu.Unlock()
	e.activeOutputs, e.pending, e.retractions, e.rejections = map[string]domain.Output{}, map[string]domain.Record{}, map[string]domain.Output{}, map[string]domain.Rejection{}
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
	for k, v := range snapshot.Rejections {
		e.rejections[k] = v
	}
}
