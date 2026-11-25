package publish

import (
	"errors"
	"path/filepath"
	"peggedstream/domain"
	"testing"
)

func TestFileStoreRecoveryAndConsumerFence(t *testing.T) {
	path := filepath.Join(t.TempDir(), "outbox.wal")
	store, err := NewFileStore(path)
	if err != nil {
		t.Fatal(err)
	}
	box, err := Open(store)
	if err != nil {
		t.Fatal(err)
	}
	if _, err = box.Commit([]domain.Output{{ID: "a", Kind: domain.MatchOutput}}, 1); err != nil {
		t.Fatal(err)
	}
	first := box.OpenConsumer("sink")
	second := box.OpenConsumer("sink")
	if _, err = box.Poll("sink", first.Generation, 0, 10); !errors.Is(err, ErrConsumerFenced) {
		t.Fatalf("old consumer not fenced: %v", err)
	}
	batches, err := box.Poll("sink", second.Generation, 0, 10)
	if err != nil || len(batches) != 1 || batches[0].Events[0].ID != "a" {
		t.Fatalf("poll %+v err=%v", batches, err)
	}
	reopened, err := Open(store)
	if err != nil {
		t.Fatal(err)
	}
	if !reopened.ContainsOutput("a") {
		t.Fatal("durable event missing after reopen")
	}
}
