package frontier

import (
	"errors"
	"peggedstream/domain"
	"testing"
)

func TestGlobalFrontierAndIdleLease(t *testing.T) {
	tr := NewTracker()
	if err := tr.Register(domain.Right, "r", "p0", 1, 100); err != nil {
		t.Fatal(err)
	}
	if err := tr.Register(domain.Right, "r", "p1", 1, 50); err != nil {
		t.Fatal(err)
	}
	if got, _ := tr.Global(domain.Right, 10); got != 50 {
		t.Fatalf("got %d", got)
	}
	if err := tr.MarkIdle(domain.Right, "r", "p1", 1, 1, 1000); err != nil {
		t.Fatal(err)
	}
	if got, _ := tr.Global(domain.Right, 10); got != 100 {
		t.Fatalf("idle exclusion got %d", got)
	}
	if got, _ := tr.Global(domain.Right, 1001); got != 50 {
		t.Fatalf("expired lease got %d", got)
	}
	if err := tr.Advance(domain.Right, "r", "p0", 1, 99); !errors.Is(err, ErrFrontierRetreat) {
		t.Fatalf("expected retreat, got %v", err)
	}
}

func TestGenerationFencesOldOwner(t *testing.T) {
	tr := NewTracker()
	_ = tr.Register(domain.Left, "l", "p", 1, 0)
	_ = tr.Register(domain.Left, "l", "p", 2, -10)
	if err := tr.Advance(domain.Left, "l", "p", 1, 20); !errors.Is(err, ErrStaleGeneration) {
		t.Fatalf("expected stale generation, got %v", err)
	}
}
