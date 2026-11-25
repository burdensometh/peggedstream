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
)

type Decision struct {
	Command   domain.Command `json:"command"`
	Duplicate bool           `json:"duplicate"`
	Digest    string         `json:"digest"`
}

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
	recordKey := command.ID.String()
	lastVersion := g.versions[recordKey]
	if lastVersion > 0 {
		if command.Version <= lastVersion {
			return Decision{}, fmt.Errorf("%w: have %d got %d", ErrStaleVersion, lastVersion, command.Version)
		}
		if command.Version != lastVersion+1 {
			return Decision{}, fmt.Errorf("%w: have %d got %d", ErrVersionGap, lastVersion, command.Version)
		}
	} else {
		pk := partitionKey(command.ID)
		lastSequence := g.lastSequence[pk]
		if command.ID.Sequence != lastSequence+1 {
			return Decision{}, fmt.Errorf("%w: partition %s expected %d got %d", ErrSequenceGap, pk, lastSequence+1, command.ID.Sequence)
		}
		if command.Version != 1 {
			return Decision{}, fmt.Errorf("%w: first version must be one", ErrVersionGap)
		}
		g.lastSequence[pk] = command.ID.Sequence
	}
	g.versions[recordKey] = command.Version
	g.requests[command.RequestID] = digest
	return Decision{Command: command, Digest: digest}, nil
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
