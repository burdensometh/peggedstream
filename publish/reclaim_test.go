package publish

import (
	"errors"
	"os"
	"path/filepath"
	"sync"
	"testing"

	"peggedstream/domain"
)

func openAppend(path string) (*os.File, error) {
	return os.OpenFile(path, os.O_APPEND|os.O_WRONLY, 0)
}

func matchOutput(id string, left, right *domain.RecordRef) domain.Output {
	return domain.Output{ID: id, Kind: domain.MatchOutput, Left: left, Right: right, Cause: "test", CreatedAt: 1}
}

func retractOutput(id, target string, left, right *domain.RecordRef) domain.Output {
	return domain.Output{ID: id, Kind: domain.RetractOutput, Left: left, Right: right, Retracts: target, Cause: "input-version-superseded", CreatedAt: 2}
}

func refs() (*domain.RecordRef, *domain.RecordRef) {
	left := &domain.RecordRef{ID: domain.RecordID{Side: domain.Left, Source: "l", Partition: "p", Sequence: 1}, Version: 1}
	right := &domain.RecordRef{ID: domain.RecordID{Side: domain.Right, Source: "r", Partition: "p", Sequence: 1}, Version: 1}
	return left, right
}

// A batch cannot be reclaimed before every registered consumer has moved past
// it, and the slowest consumer — not the fastest — sets the watermark.
func TestReclaimWaitsForSlowestConsumer(t *testing.T) {
	box, err := Open(NewMemoryStore())
	if err != nil {
		t.Fatal(err)
	}
	left, right := refs()
	if _, err = box.Commit([]domain.Output{matchOutput("o1", left, right)}, 1); err != nil {
		t.Fatal(err)
	}
	if _, err = box.Commit([]domain.Output{matchOutput("o2", left, right)}, 1); err != nil {
		t.Fatal(err)
	}
	fast := box.OpenConsumer("fast")
	slow := box.OpenConsumer("slow")
	noActive := map[string]struct{}{}

	if err = box.Ack("fast", fast.Generation, 2); err != nil {
		t.Fatal(err)
	}
	// Slow consumer has acked nothing: nothing may be reclaimed.
	report, err := box.Reclaim(1, noActive)
	if err != nil {
		t.Fatal(err)
	}
	if report.ReclaimedBatches != 0 || report.StopReason != "consumer-watermark" {
		t.Fatalf("reclaimed past slow consumer: %+v", report)
	}
	if len(box.LiveBatches()) != 2 {
		t.Fatal("batch bodies were dropped below the watermark")
	}

	if err = box.Ack("slow", slow.Generation, 1); err != nil {
		t.Fatal(err)
	}
	report, err = box.Reclaim(1, noActive)
	if err != nil {
		t.Fatal(err)
	}
	// Only batch 1 is below both acks; batch 2 stays live.
	if report.ReclaimedBatches != 1 || report.HighWater != 1 {
		t.Fatalf("expected prefix of one reclaimed, got %+v", report)
	}
	if len(box.LiveBatches()) != 1 || box.LiveBatches()[0].ID != 2 {
		t.Fatalf("live batches after partial reclaim: %+v", box.LiveBatches())
	}
	if _, ok := box.CompactUnit("o1"); !ok {
		t.Fatal("compact evidence missing for reclaimed o1")
	}
	if _, ok := box.CompactUnit("o2"); ok {
		t.Fatal("live output leaked into compact index")
	}
}

// With no consumers registered, reclamation must keep the whole log: no reader
// has ever had a chance to see it.
func TestReclaimNoConsumersKeepsEverything(t *testing.T) {
	box, _ := Open(NewMemoryStore())
	left, right := refs()
	if _, err := box.Commit([]domain.Output{matchOutput("o1", left, right)}, 1); err != nil {
		t.Fatal(err)
	}
	report, err := box.Reclaim(1, map[string]struct{}{})
	if err != nil {
		t.Fatal(err)
	}
	if report.ReclaimedBatches != 0 || len(box.LiveBatches()) != 1 {
		t.Fatalf("reclaimed without any consumer: %+v", report)
	}
}

// An output that is still an active join result blocks reclamation even when
// all consumers have acknowledged the batch.
func TestReclaimBlocksOnActiveOutput(t *testing.T) {
	box, _ := Open(NewMemoryStore())
	left, right := refs()
	if _, err := box.Commit([]domain.Output{matchOutput("o1", left, right)}, 1); err != nil {
		t.Fatal(err)
	}
	c := box.OpenConsumer("sink")
	if err := box.Ack("sink", c.Generation, 1); err != nil {
		t.Fatal(err)
	}
	report, err := box.Reclaim(1, map[string]struct{}{"o1": {}})
	if err != nil {
		t.Fatal(err)
	}
	if report.ReclaimedBatches != 0 {
		t.Fatalf("active output was reclaimed: %+v", report)
	}
	if report.StopReason == "" || report.StoppedAtBatch != 1 {
		t.Fatalf("expected stop at batch 1, got %+v", report)
	}
	// Once the output is no longer active (e.g. a later revision retracted it),
	// the same prefix becomes reclaimable.
	report, err = box.Reclaim(1, map[string]struct{}{})
	if err != nil || report.ReclaimedBatches != 1 {
		t.Fatalf("batch not reclaimed after output retired: %+v err=%v", report, err)
	}
}

// A retraction batch can only be compacted once its target already lives in
// compact evidence; otherwise the retraction chain could not be reconstructed.
func TestReclaimRetractionChainRequiresCompactTarget(t *testing.T) {
	box, _ := Open(NewMemoryStore())
	left, right := refs()
	// Batch 1: original match. Batch 2: retraction of that match plus a
	// replacement match.
	if _, err := box.Commit([]domain.Output{matchOutput("o1", left, right)}, 1); err != nil {
		t.Fatal(err)
	}
	replacementLeft := *left
	replacementLeft.Version = 2
	replacementRight := *right
	if _, err := box.Commit([]domain.Output{
		retractOutput("r1", "o1", left, right),
		matchOutput("o2", &replacementLeft, &replacementRight),
	}, 2); err != nil {
		t.Fatal(err)
	}
	c := box.OpenConsumer("sink")
	if err := box.Ack("sink", c.Generation, 2); err != nil {
		t.Fatal(err)
	}
	noActive := map[string]struct{}{}

	// First pass: batch 1 compacts; batch 2 cannot, because r1 still points at
	// o1 and the check runs against the pre-marker state... but the marker for
	// batch 1 is applied within the same pass, so simulate the chain: batch 1
	// must be eligible first and batch 2 only after o1 is compact.
	report, err := box.Reclaim(1, noActive)
	if err != nil {
		t.Fatal(err)
	}
	if report.ReclaimedBatches != 2 {
		t.Fatalf("expected whole chain compacted in order, got %+v", report)
	}
	unit, ok := box.CompactUnit("r1")
	if !ok {
		t.Fatal("retraction compact unit missing")
	}
	if unit.Retracts != "o1" {
		t.Fatalf("retraction link lost: %+v", unit)
	}
	if target, ok := box.CompactUnit("o1"); !ok || target.Kind != domain.MatchOutput {
		t.Fatal("retraction target missing from compact evidence")
	}

	// A dangling retraction (target never published) must still be refused.
	box2, _ := Open(NewMemoryStore())
	if _, err := box2.Commit([]domain.Output{retractOutput("rx", "ghost", left, right)}, 1); err != nil {
		t.Fatal(err)
	}
	c2 := box2.OpenConsumer("sink")
	if err := box2.Ack("sink", c2.Generation, 1); err != nil {
		t.Fatal(err)
	}
	report, err = box2.Reclaim(1, noActive)
	if err != nil {
		t.Fatal(err)
	}
	if report.ReclaimedBatches != 0 || report.StopReason != "retraction-target-missing:ghost" {
		t.Fatalf("dangling retraction was compacted: %+v", report)
	}
}

// Compacted output ids remain discoverable through ContainsOutput, which is what
// WAL replay relies on to avoid double-publishing recovered outputs.
func TestReclaimPreservesOutputReferences(t *testing.T) {
	box, _ := Open(NewMemoryStore())
	left, right := refs()
	if _, err := box.Commit([]domain.Output{matchOutput("o1", left, right)}, 1); err != nil {
		t.Fatal(err)
	}
	c := box.OpenConsumer("sink")
	if err := box.Ack("sink", c.Generation, 1); err != nil {
		t.Fatal(err)
	}
	if _, err := box.Reclaim(1, map[string]struct{}{}); err != nil {
		t.Fatal(err)
	}
	if !box.ContainsOutput("o1") {
		t.Fatal("reclaimed output no longer discoverable")
	}
	if box.ContainsOutput("never-published") {
		t.Fatal("unknown id reported as contained")
	}
}

// Reclaim is idempotent: repeated passes with no new safe prefix change nothing.
func TestReclaimIdempotent(t *testing.T) {
	box, _ := Open(NewMemoryStore())
	left, right := refs()
	if _, err := box.Commit([]domain.Output{matchOutput("o1", left, right)}, 1); err != nil {
		t.Fatal(err)
	}
	c := box.OpenConsumer("sink")
	_ = box.Ack("sink", c.Generation, 1)
	first, err := box.Reclaim(1, map[string]struct{}{})
	if err != nil || first.ReclaimedBatches != 1 {
		t.Fatalf("first reclaim: %+v err=%v", first, err)
	}
	second, err := box.Reclaim(1, map[string]struct{}{})
	if err != nil || second.ReclaimedBatches != 0 || second.HighWater != 1 {
		t.Fatalf("second reclaim was not a no-op: %+v err=%v", second, err)
	}
	if len(box.CompactUnits()) != 1 {
		t.Fatal("compact units duplicated on repeated reclaim")
	}
}

// Reopening after compaction rebuilds compact evidence from durable markers and
// keeps batch ids contiguous after the compacted prefix — including when the
// reclaim marker was the last thing written before a crash.
func TestReclaimResumeAfterReopen(t *testing.T) {
	path := filepath.Join(t.TempDir(), "outbox.wal")
	store, err := NewFileStore(path)
	if err != nil {
		t.Fatal(err)
	}
	box, err := Open(store)
	if err != nil {
		t.Fatal(err)
	}
	left, right := refs()
	if _, err = box.Commit([]domain.Output{matchOutput("o1", left, right)}, 1); err != nil {
		t.Fatal(err)
	}
	if _, err = box.Commit([]domain.Output{matchOutput("o2", left, right)}, 1); err != nil {
		t.Fatal(err)
	}
	c := box.OpenConsumer("sink")
	if err = box.Ack("sink", c.Generation, 1); err != nil {
		t.Fatal(err)
	}
	report, err := box.Reclaim(1, map[string]struct{}{})
	if err != nil || report.HighWater != 1 {
		t.Fatalf("reclaim: %+v err=%v", report, err)
	}

	reopened, err := Open(store)
	if err != nil {
		t.Fatal(err)
	}
	if reopened.ReclaimedThrough() != 1 {
		t.Fatalf("high water lost on reopen: %d", reopened.ReclaimedThrough())
	}
	unit, ok := reopened.CompactUnit("o1")
	if !ok || unit.Digest == "" {
		t.Fatalf("compact evidence not rebuilt: %+v ok=%v", unit, ok)
	}
	if !reopened.ContainsOutput("o1") {
		t.Fatal("reclaimed reference lost across reopen")
	}
	live := reopened.LiveBatches()
	if len(live) != 1 || live[0].ID != 2 {
		t.Fatalf("live tail wrong after reopen: %+v", live)
	}
	// New batches continue the sequence after the compacted prefix.
	next, err := reopened.Commit([]domain.Output{matchOutput("o3", left, right)}, 1)
	if err != nil || next.ID != 3 {
		t.Fatalf("batch id did not continue prefix: %+v err=%v", next, err)
	}
}

// A new consumer generation starts behind the live log; its old ack position
// must not keep reclaimed batches "protected" nor let it read compacted bodies.
func TestConsumerGenerationFenceAfterCompaction(t *testing.T) {
	box, _ := Open(NewMemoryStore())
	left, right := refs()
	if _, err := box.Commit([]domain.Output{matchOutput("o1", left, right)}, 1); err != nil {
		t.Fatal(err)
	}
	first := box.OpenConsumer("sink")
	if err := box.Ack("sink", first.Generation, 1); err != nil {
		t.Fatal(err)
	}
	if _, err := box.Reclaim(1, map[string]struct{}{}); err != nil {
		t.Fatal(err)
	}
	second := box.OpenConsumer("sink")
	if second.Generation <= first.Generation {
		t.Fatal("generation did not advance")
	}
	// Old generation is fenced.
	if _, err := box.Poll("sink", first.Generation, 0, 10); !errors.Is(err, ErrConsumerFenced) {
		t.Fatalf("old generation not fenced: %v", err)
	}
	// New generation only sees surviving live batches; compacted bodies are gone.
	batches, err := box.Poll("sink", second.Generation, 0, 10)
	if err != nil {
		t.Fatal(err)
	}
	if len(batches) != 0 {
		t.Fatalf("new generation saw compacted batches: %+v", batches)
	}
	// The new generation cannot ack a batch id above the current log head.
	if err := box.Ack("sink", second.Generation, 99); err == nil {
		t.Fatal("ack of unknown batch accepted")
	}
}

// Snapshot/restore round-trips both the compact index and the high-water mark.
func TestReclaimSnapshotRestoreRoundTrip(t *testing.T) {
	box, _ := Open(NewMemoryStore())
	left, right := refs()
	if _, err := box.Commit([]domain.Output{matchOutput("o1", left, right)}, 1); err != nil {
		t.Fatal(err)
	}
	c := box.OpenConsumer("sink")
	_ = box.Ack("sink", c.Generation, 1)
	if _, err := box.Reclaim(1, map[string]struct{}{}); err != nil {
		t.Fatal(err)
	}
	snapshot := box.Snapshot()

	restored, _ := Open(NewMemoryStore())
	restored.Restore(snapshot)
	if restored.ReclaimedThrough() != 1 {
		t.Fatalf("high water not restored: %d", restored.ReclaimedThrough())
	}
	if _, ok := restored.CompactUnit("o1"); !ok {
		t.Fatal("compact unit not restored")
	}
	if !restored.ContainsOutput("o1") {
		t.Fatal("reclaimed reference not restored")
	}
	next, err := restored.Commit([]domain.Output{matchOutput("o2", left, right)}, 1)
	if err != nil || next.ID != 2 {
		t.Fatalf("sequence after restore wrong: %+v err=%v", next, err)
	}
}

// The physical file after a reclaim contains exactly one compact marker plus
// the surviving batch frames, all still checksum-framed and independently
// reloadable. Repeated reclaims collapse markers rather than accumulating them.
func TestFileStoreRewriteIsSelfContained(t *testing.T) {
	path := filepath.Join(t.TempDir(), "outbox.wal")
	store, err := NewFileStore(path)
	if err != nil {
		t.Fatal(err)
	}
	box, err := Open(store)
	if err != nil {
		t.Fatal(err)
	}
	left, right := refs()
	for _, id := range []string{"o1", "o2", "o3"} {
		if _, err := box.Commit([]domain.Output{matchOutput(id, left, right)}, 1); err != nil {
			t.Fatal(err)
		}
	}
	c := box.OpenConsumer("sink")

	// Compact the first batch.
	_ = box.Ack("sink", c.Generation, 1)
	if _, err := box.Reclaim(1, map[string]struct{}{}); err != nil {
		t.Fatal(err)
	}
	batches, markers, err := store.Load()
	if err != nil {
		t.Fatal(err)
	}
	if len(batches) != 2 || len(markers) != 1 || markers[0].HighWater != 1 {
		t.Fatalf("file after first reclaim: batches=%d markers=%d", len(batches), len(markers))
	}
	if len(markers[0].Units) != 1 || markers[0].Units[0].OutputID != "o1" {
		t.Fatalf("marker units wrong: %+v", markers[0].Units)
	}

	// Compact two more; the old marker must be superseded by a single marker
	// carrying every compacted unit.
	_ = box.Ack("sink", c.Generation, 3)
	if _, err := box.Reclaim(1, map[string]struct{}{}); err != nil {
		t.Fatal(err)
	}
	batches, markers, err = store.Load()
	if err != nil {
		t.Fatal(err)
	}
	if len(batches) != 0 || len(markers) != 1 {
		t.Fatalf("file after full reclaim: batches=%d markers=%d", len(batches), len(markers))
	}
	if markers[0].HighWater != 3 || len(markers[0].Units) != 3 {
		t.Fatalf("collapsed marker wrong: high=%d units=%d", markers[0].HighWater, len(markers[0].Units))
	}

	// A fresh opener reconstructs everything from that single self-contained
	// file: no external state, no dangling references.
	reopened, err := Open(store)
	if err != nil {
		t.Fatal(err)
	}
	if reopened.ReclaimedThrough() != 3 {
		t.Fatalf("reopened high water: %d", reopened.ReclaimedThrough())
	}
	for _, id := range []string{"o1", "o2", "o3"} {
		unit, ok := reopened.CompactUnit(id)
		if !ok || unit.Digest == "" {
			t.Fatalf("unit %s not reconstructed: %+v", id, unit)
		}
	}
}

// A corrupt tail on the rewritten file is rejected rather than silently
// truncated, preserving the torn-write safety guarantee of the original log.
func TestFileStoreRejectCorruptCompactedFile(t *testing.T) {
	path := filepath.Join(t.TempDir(), "outbox.wal")
	store, _ := NewFileStore(path)
	box, _ := Open(store)
	left, right := refs()
	_, _ = box.Commit([]domain.Output{matchOutput("o1", left, right)}, 1)
	c := box.OpenConsumer("sink")
	_ = box.Ack("sink", c.Generation, 1)
	if _, err := box.Reclaim(1, map[string]struct{}{}); err != nil {
		t.Fatal(err)
	}
	// Append garbage resembling a frame header with an impossible length tail.
	file, err := openAppend(path)
	if err != nil {
		t.Fatal(err)
	}
	_, _ = file.Write([]byte{0, 0, 0, 0, 0, 0, 0, 9, 1, 2})
	_ = file.Close()
	if _, err := Open(store); err == nil {
		t.Fatal("corrupt compacted tail was accepted")
	}
}

// Concurrent acks, polls and reclaims must never drop a batch below the true
// minimum ack watermark nor lose a reference. Run under -race.
func TestReclaimConcurrentConsumersAndReclaim(t *testing.T) {
	box, _ := Open(NewMemoryStore())
	left, right := refs()
	const batches = 50
	for i := 1; i <= batches; i++ {
		id := "o" + itoaPub(uint64(i))
		if _, err := box.Commit([]domain.Output{matchOutput(id, left, right)}, 1); err != nil {
			t.Fatal(err)
		}
	}
	// Two consumers advance at different paces; both outputs are immediately
	// inactive so only the watermark gates reclaim.
	fast := box.OpenConsumer("fast")
	slow := box.OpenConsumer("slow")
	noActive := map[string]struct{}{}

	var wg sync.WaitGroup
	wg.Add(3)
	go func() {
		defer wg.Done()
		for b := uint64(1); b <= batches; b++ {
			if err := box.Ack("fast", fast.Generation, b); err != nil {
				t.Error(err)
				return
			}
		}
	}()
	go func() {
		defer wg.Done()
		for b := uint64(1); b <= batches; b++ {
			if err := box.Ack("slow", slow.Generation, b); err != nil {
				t.Error(err)
				return
			}
			if _, err := box.Poll("slow", slow.Generation, b-1, 5); err != nil {
				t.Error(err)
				return
			}
		}
	}()
	go func() {
		defer wg.Done()
		for {
			report, err := box.Reclaim(1, noActive)
			if err != nil {
				t.Error(err)
				return
			}
			if report.HighWater >= batches {
				return
			}
		}
	}()
	wg.Wait()

	if box.ReclaimedThrough() != batches {
		t.Fatalf("final high water %d want %d", box.ReclaimedThrough(), batches)
	}
	if len(box.LiveBatches()) != 0 {
		t.Fatalf("live batches remain: %d", len(box.LiveBatches()))
	}
	if len(box.CompactUnits()) != batches {
		t.Fatalf("compact units %d want %d", len(box.CompactUnits()), batches)
	}
	for i := 1; i <= batches; i++ {
		id := "o" + itoaPub(uint64(i))
		if !box.ContainsOutput(id) {
			t.Fatalf("lost reference to %s", id)
		}
	}
}

func itoaPub(n uint64) string {
	if n == 0 {
		return "0"
	}
	var buf [20]byte
	i := len(buf)
	for n > 0 {
		i--
		buf[i] = byte('0' + n%10)
		n /= 10
	}
	return string(buf[i:])
}
