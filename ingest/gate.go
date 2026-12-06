package ingest

import (
	"errors"
	"fmt"
	"sync"

	"peggedstream/domain"
)

var (
	ErrSequenceGap  = errors.New("partition sequence gap")
	ErrStaleVersion = errors.New("record version is not newer")
	ErrVersionGap   = errors.New("record version gap")
	ErrRequestReuse = errors.New("request id is already bound to another command")
	ErrPairShape    = errors.New("paired transaction must contain exactly one left and one right command")
)

type Decision struct {
	Command   domain.Command `json:"command"`
	Duplicate bool           `json:"duplicate"`
	Digest    string         `json:"digest"`
}

// PairDecision is the gate verdict for an atomic left/right transaction.
// When Duplicate is true the pair request id is already bound to the same
// pair digest and no gate state was changed.
type PairDecision struct {
	Pair      domain.PairCommand `json:"pair"`
	Left      Decision           `json:"left"`
	Right     Decision           `json:"right"`
	Duplicate bool               `json:"duplicate"`
	Digest    string             `json:"digest"`
}

// PairCommand is the paired transaction request, re-exported from the gate
// package so callers can name the admission boundary and the durable domain
// type with the same identity.
type PairCommand = domain.PairCommand

type GateSnapshot struct {
	LastSequence map[string]uint64 `json:"last_sequence"`
	Versions     map[string]uint64 `json:"versions"`
	Requests     map[string]string `json:"requests"`
}

type Gate struct {
	mu           sync.Mutex
	lastSequence map[string]uint64
	versions     map[string]uint64
	requests     map[string]string
}

func NewGate() *Gate {
	return &Gate{lastSequence: map[string]uint64{}, versions: map[string]uint64{}, requests: map[string]string{}}
}

func partitionKey(id domain.RecordID) string {
	return string(id.Side) + "/" + id.Source + "/" + id.Partition
}

// gateTransition describes the gate writes one accepted command requires.
// It is computed by evaluateLocked against the committed state so a pair can
// dry-run both sides before any map is mutated.
type gateTransition struct {
	recordKey    string
	partitionKey string
	setSequence  bool
	sequence     uint64
	version      uint64
}

func (g *Gate) Decide(command domain.Command) (Decision, error) {
	if err := command.Validate(); err != nil {
		return Decision{}, err
	}
	digest := command.Digest()
	g.mu.Lock()
	defer g.mu.Unlock()
	if bound, ok := g.requests[command.RequestID]; ok {
		if bound != digest {
			return Decision{}, fmt.Errorf("%w: %s", ErrRequestReuse, command.RequestID)
		}
		return Decision{Command: command, Duplicate: true, Digest: digest}, nil
	}
	transition, err := g.evaluateLocked(command)
	if err != nil {
		return Decision{}, err
	}
	g.applyTransitionLocked(transition)
	g.requests[command.RequestID] = digest
	return Decision{Command: command, Digest: digest}, nil
}

// DecidePair jointly validates the two independent partitions of a paired
// transaction and then records every gate transition under the single pair
// request identity. Both sides are checked against the committed state
// before any mutation, so a sequence or version failure on either side
// leaves the gate exactly as it was.
func (g *Gate) DecidePair(pair domain.PairCommand) (PairDecision, error) {
	if err := pair.Validate(); err != nil {
		return PairDecision{}, err
	}
	if pair.Left.ID.Side != domain.Left || pair.Right.ID.Side != domain.Right {
		return PairDecision{}, ErrPairShape
	}
	pairDigest := pair.Digest()
	g.mu.Lock()
	defer g.mu.Unlock()
	if bound, ok := g.requests[pair.RequestID]; ok {
		if bound != pairDigest {
			return PairDecision{}, fmt.Errorf("%w: %s", ErrRequestReuse, pair.RequestID)
		}
		return PairDecision{Pair: pair, Duplicate: true, Digest: pairDigest}, nil
	}
	// The two records live in disjoint partition/record key spaces (their
	// sides differ), so evaluating both against the current committed state
	// is a true joint validation of two independent partitions.
	leftTransition, err := g.evaluateLocked(pair.Left)
	if err != nil {
		return PairDecision{}, fmt.Errorf("left partition rejected: %w", err)
	}
	rightTransition, err := g.evaluateLocked(pair.Right)
	if err != nil {
		return PairDecision{}, fmt.Errorf("right partition rejected: %w", err)
	}
	g.applyTransitionLocked(leftTransition)
	g.applyTransitionLocked(rightTransition)
	g.requests[pair.RequestID] = pairDigest
	return PairDecision{
		Pair:   pair,
		Left:   Decision{Command: pair.Left, Digest: pair.Left.Digest()},
		Right:  Decision{Command: pair.Right, Digest: pair.Right.Digest()},
		Digest: pairDigest,
	}, nil
}

// evaluateLocked applies the sequence/version rules of one command against
// the current gate state and returns the transition that must be committed
// if the command is accepted. It never mutates the gate.
func (g *Gate) evaluateLocked(command domain.Command) (gateTransition, error) {
	recordKey := command.ID.String()
	transition := gateTransition{recordKey: recordKey, version: command.Version}
	lastVersion := g.versions[recordKey]
	if lastVersion > 0 {
		if command.Version <= lastVersion {
			return transition, fmt.Errorf("%w: have %d got %d", ErrStaleVersion, lastVersion, command.Version)
		}
		if command.Version != lastVersion+1 {
			return transition, fmt.Errorf("%w: have %d got %d", ErrVersionGap, lastVersion, command.Version)
		}
		return transition, nil
	}
	pk := partitionKey(command.ID)
	transition.partitionKey = pk
	transition.setSequence = true
	transition.sequence = command.ID.Sequence
	lastSequence := g.lastSequence[pk]
	if command.ID.Sequence != lastSequence+1 {
		return transition, fmt.Errorf("%w: partition %s expected %d got %d", ErrSequenceGap, pk, lastSequence+1, command.ID.Sequence)
	}
	if command.Version != 1 {
		return transition, fmt.Errorf("%w: first version must be one", ErrVersionGap)
	}
	return transition, nil
}

func (g *Gate) applyTransitionLocked(transition gateTransition) {
	if transition.setSequence {
		g.lastSequence[transition.partitionKey] = transition.sequence
	}
	g.versions[transition.recordKey] = transition.version
}

func (g *Gate) Snapshot() GateSnapshot {
	g.mu.Lock()
	defer g.mu.Unlock()
	return GateSnapshot{LastSequence: clone(g.lastSequence), Versions: clone(g.versions), Requests: clone(g.requests)}
}

func (g *Gate) Restore(snapshot GateSnapshot) {
	g.mu.Lock()
	defer g.mu.Unlock()
	g.lastSequence = clone(snapshot.LastSequence)
	g.versions = clone(snapshot.Versions)
	g.requests = clone(snapshot.Requests)
}

func clone[K comparable, V any](src map[K]V) map[K]V {
	dst := make(map[K]V, len(src))
	for k, v := range src {
		dst[k] = v
	}
	return dst
}
