package replay

import (
	"sort"
	"sync"

	"peggedstream/domain"
)

type EvidenceSnapshot struct {
	Edges []domain.EvidenceEdge `json:"edges"`
}

type Evidence struct {
	mu    sync.RWMutex
	edges map[string]domain.EvidenceEdge
}

func NewEvidence() *Evidence { return &Evidence{edges: map[string]domain.EvidenceEdge{}} }

func edgeKey(edge domain.EvidenceEdge) string {
	return edge.From + "\x00" + edge.Kind + "\x00" + edge.To
}

func (e *Evidence) Add(edge domain.EvidenceEdge) {
	e.mu.Lock()
	defer e.mu.Unlock()
	e.edges[edgeKey(edge)] = edge
}

func (e *Evidence) Around(node string) []domain.EvidenceEdge {
	e.mu.RLock()
	defer e.mu.RUnlock()
	var out []domain.EvidenceEdge
	for _, edge := range e.edges {
		if edge.From == node || edge.To == node {
			out = append(out, edge)
		}
	}
	sort.Slice(out, func(i, j int) bool { return edgeKey(out[i]) < edgeKey(out[j]) })
	return out
}

func (e *Evidence) Snapshot() EvidenceSnapshot {
	e.mu.RLock()
	defer e.mu.RUnlock()
	out := make([]domain.EvidenceEdge, 0, len(e.edges))
	for _, edge := range e.edges {
		out = append(out, edge)
	}
	sort.Slice(out, func(i, j int) bool { return edgeKey(out[i]) < edgeKey(out[j]) })
	return EvidenceSnapshot{Edges: out}
}

func (e *Evidence) Restore(snapshot EvidenceSnapshot) {
	e.mu.Lock()
	defer e.mu.Unlock()
	e.edges = map[string]domain.EvidenceEdge{}
	for _, edge := range snapshot.Edges {
		e.edges[edgeKey(edge)] = edge
	}
}
