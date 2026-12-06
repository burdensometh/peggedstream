package runtime

import (
	"path/filepath"
	"peggedstream/domain"
	"testing"
	"time"
)

func reclaimWindow() domain.Window {
	return domain.Window{Before: 10, After: 10, LowerInclusive: true, UpperInclusive: true}
}

func upsert(side domain.Side, seq, version uint64, when int64) domain.Command {
	return domain.Command{
		RequestID: "req-" + string(side) + "-" + itoa(seq) + "-" + itoa(version),
		Kind:      domain.Upsert,
		ID:        domain.RecordID{Side: side, Source: string(side), Partition: "p", Sequence: seq},
		Key:       "k", EventTime: when, Version: version,
	}
}

func itoa(n uint64) string {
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

// Consumer ack positions (and hence the reclaim watermark) survive a checkpoint
// restart even though the batch log is the authority for published state.
func TestRuntimeReclaimWatermarkSurvivesRestart(t *testing.T) {
	dir := filepath.Join(t.TempDir(), "data")
	config := Config{DataDir: dir, Contract: "wm", Window: reclaimWindow()}
	rt, err := Open(config, func() time.Time { return time.Unix(0, 100) })
	if err != nil {
		t.Fatal(err)
	}
	if _, err = rt.Ingest(upsert(domain.Right, 1, 1, 105)); err != nil {
		t.Fatal(err)
	}
	if _, err = rt.Ingest(upsert(domain.Left, 1, 1, 100)); err != nil {
		t.Fatal(err)
	}
	del := upsert(domain.Left, 1, 2, 100)
	del.RequestID = "req-delete"
	del.Kind = domain.Delete
	del.Payload = nil
	if _, err = rt.Ingest(del); err != nil {
		t.Fatal(err)
	}
	sink := rt.OpenConsumer("sink")
	if err = rt.Ack("sink", sink.Generation, 2); err != nil {
		t.Fatal(err)
	}
	if _, err = rt.Checkpoint(); err != nil {
		t.Fatal(err)
	}

	reopened, err := Open(config, func() time.Time { return time.Unix(0, 100) })
	if err != nil {
		t.Fatal(err)
	}
	// No re-registration of the consumer: its ack survived the restart, so the
	// reclaim watermark is already at two and reclaim proceeds immediately.
	report, err := reopened.Reclaim()
	if err != nil {
		t.Fatal(err)
	}
	if report.HighWater != 2 || report.ReclaimedBatches != 2 {
		t.Fatalf("watermark did not survive restart, report=%+v", report)
	}
	consumers := reopened.ConsumersList()
	if len(consumers) != 1 || consumers[0].Name != "sink" || consumers[0].AckBatch != 2 {
		t.Fatalf("consumer not restored: %+v", consumers)
	}
}

// End-to-end: a match is published, amended (retract + replacement), both
// consumers acknowledge, and reclaim keeps the retraction chain explainable
// through compact evidence while dropping only safe bodies. A batch holding an
// still-active result is retained until a later revision retires it.
func TestRuntimeReclaimAmendmentChain(t *testing.T) {
	dir := filepath.Join(t.TempDir(), "data")
	clock := time.Unix(0, 100)
	rt, err := Open(Config{DataDir: dir, Contract: "chain", Window: reclaimWindow()}, func() time.Time { return clock })
	if err != nil {
		t.Fatal(err)
	}
	if _, err = rt.Ingest(upsert(domain.Right, 1, 1, 105)); err != nil {
		t.Fatal(err)
	}
	first, err := rt.Ingest(upsert(domain.Left, 1, 1, 100))
	if err != nil || len(first.Events) != 1 {
		t.Fatalf("match batch: %+v err=%v", first, err)
	}
	matchID := first.Events[0].ID

	// Amend the left record: retraction then replacement in one durable batch.
	amended := upsert(domain.Left, 1, 2, 100)
	amended.RequestID = "req-amend"
	correction, err := rt.Ingest(amended)
	if err != nil || len(correction.Events) != 2 {
		t.Fatalf("amendment batch: %+v err=%v", correction, err)
	}
	var retractID, replacementID string
	for _, out := range correction.Events {
		if out.Kind == domain.RetractOutput {
			retractID = out.ID
			if out.Retracts != matchID {
				t.Fatalf("retraction target wrong: %+v", out)
			}
		}
		if out.Kind == domain.MatchOutput {
			replacementID = out.ID
		}
	}
	if retractID == "" || replacementID == "" {
		t.Fatal("amendment did not produce retract + replacement")
	}

	// Delete the amended record to retire the replacement: now no output from
	// either batch remains an active join result.
	deleteCmd := upsert(domain.Left, 1, 3, 100)
	deleteCmd.RequestID = "req-delete"
	deleteCmd.Kind = domain.Delete
	deleteCmd.Payload = nil
	retire, err := rt.Ingest(deleteCmd)
	if err != nil || len(retire.Events) != 1 || retire.Events[0].Kind != domain.RetractOutput {
		t.Fatalf("delete did not retract replacement: %+v err=%v", retire, err)
	}

	sinkA := rt.OpenConsumer("a")
	sinkB := rt.OpenConsumer("b")

	// Before any ack, reclaim must keep everything.
	report, err := rt.Reclaim()
	if err != nil || report.ReclaimedBatches != 0 {
		t.Fatalf("reclaimed before acks: %+v err=%v", report, err)
	}

	// One fast, one slow consumer.
	if err = rt.Ack("a", sinkA.Generation, 3); err != nil {
		t.Fatal(err)
	}
	report, _ = rt.Reclaim()
	if report.ReclaimedBatches != 0 {
		t.Fatalf("fast consumer pulled watermark: %+v", report)
	}
	if err = rt.Ack("b", sinkB.Generation, 2); err != nil {
		t.Fatal(err)
	}
	// Batches 1 and 2 are past both acks and hold no active outputs; batch 3 is
	// only acked by a, so the prefix stops at two.
	report, err = rt.Reclaim()
	if err != nil || report.ReclaimedBatches != 2 || report.HighWater != 2 {
		t.Fatalf("expected two prefix batches reclaimed: %+v err=%v", report, err)
	}

	// Compact evidence preserves the original match and its input refs.
	unit, ok := rt.LookupOutput(matchID)
	if !ok || unit.Digest == "" || unit.Left == nil || unit.Right == nil {
		t.Fatalf("compact evidence for original match missing: %+v ok=%v", unit, ok)
	}
	// The retraction chain stays reconstructable: retract -> original match.
	retractUnit, ok := rt.LookupOutput(retractID)
	if !ok || retractUnit.Retracts != matchID {
		t.Fatalf("retraction link lost in compact evidence: %+v", retractUnit)
	}

	// Slow consumer catches up; the final batch compacts too.
	if err = rt.Ack("b", sinkB.Generation, 3); err != nil {
		t.Fatal(err)
	}
	report, err = rt.Reclaim()
	if err != nil || report.ReclaimedBatches != 1 || report.HighWater != 3 {
		t.Fatalf("final batch not reclaimed: %+v err=%v", report, err)
	}
	if len(rt.CompactUnits()) != 4 {
		t.Fatalf("want four compact units, got %+v", rt.CompactUnits())
	}
	if _, ok := rt.LookupOutput(replacementID); !ok {
		t.Fatal("replacement missing from compact evidence")
	}
}

// A checkpoint followed by a reopen must preserve the compaction high-water
// mark, compact evidence and the live tail, and new batches must continue the
// sequence without resurrecting reclaimed bodies.
func TestRuntimeReclaimSurvivesCheckpointAndReopen(t *testing.T) {
	dir := filepath.Join(t.TempDir(), "data")
	clock := time.Unix(0, 100)
	config := Config{DataDir: dir, Contract: "dur", Window: reclaimWindow()}
	rt, err := Open(config, func() time.Time { return clock })
	if err != nil {
		t.Fatal(err)
	}
	if _, err = rt.Ingest(upsert(domain.Right, 1, 1, 105)); err != nil {
		t.Fatal(err)
	}
	batch, err := rt.Ingest(upsert(domain.Left, 1, 1, 100))
	if err != nil {
		t.Fatal(err)
	}
	matchID := batch.Events[0].ID
	// Retire the active match via a delete so its batch is reclaimable.
	deleteCmd := upsert(domain.Left, 1, 2, 100)
	deleteCmd.RequestID = "req-delete"
	deleteCmd.Kind = domain.Delete
	deleteCmd.Payload = nil
	if _, err = rt.Ingest(deleteCmd); err != nil {
		t.Fatal(err)
	}
	sink := rt.OpenConsumer("sink")
	if err = rt.Ack("sink", sink.Generation, 2); err != nil {
		t.Fatal(err)
	}
	report, err := rt.Reclaim()
	if err != nil || report.HighWater != 2 {
		t.Fatalf("reclaim: %+v err=%v", report, err)
	}
	if _, ok := rt.LookupOutput(matchID); !ok {
		t.Fatal("compact evidence missing before checkpoint")
	}
	if _, err = rt.Checkpoint(); err != nil {
		t.Fatal(err)
	}

	reopened, err := Open(config, func() time.Time { return clock })
	if err != nil {
		t.Fatal(err)
	}
	if reopened.ReclaimedThrough() != 2 {
		t.Fatalf("high water lost: %d", reopened.ReclaimedThrough())
	}
	if _, ok := reopened.LookupOutput(matchID); !ok {
		t.Fatal("compact evidence lost across checkpoint reopen")
	}
	if len(reopened.CompactUnits()) != 2 {
		t.Fatalf("compact units after reopen: %+v", reopened.CompactUnits())
	}
	// A new consumer only sees the surviving live tail (none here).
	fresh := reopened.OpenConsumer("fresh")
	polled, err := reopened.Poll("fresh", fresh.Generation, 0, 10)
	if err != nil || len(polled) != 0 {
		t.Fatalf("compacted body leaked to new consumer: %+v err=%v", polled, err)
	}

	// Subsequent publication keeps batch ids contiguous after the compacted
	// prefix. The surviving right record matches the new left immediately, so
	// the next durable batch must take the first id after the high-water mark.
	next, err := reopened.Ingest(upsert(domain.Left, 2, 1, 106))
	if err != nil {
		t.Fatal(err)
	}
	if next.ID != 3 || len(next.Events) != 1 || next.Events[0].Kind != domain.MatchOutput {
		t.Fatalf("new batch did not continue after prefix: %+v", next)
	}
	if reopened.ReclaimedThrough() != 2 {
		t.Fatalf("high water changed after new publish: %d", reopened.ReclaimedThrough())
	}
}

// Reopening without a checkpoint relies purely on the rewritten outbox log: the
// compact marker and surviving batches must reconstruct identical state.
func TestRuntimeReclaimResumeFromLogOnly(t *testing.T) {
	dir := filepath.Join(t.TempDir(), "data")
	config := Config{DataDir: dir, Contract: "logonly", Window: reclaimWindow()}
	rt, err := Open(config, func() time.Time { return time.Unix(0, 100) })
	if err != nil {
		t.Fatal(err)
	}
	if _, err = rt.Ingest(upsert(domain.Right, 1, 1, 105)); err != nil {
		t.Fatal(err)
	}
	first, err := rt.Ingest(upsert(domain.Left, 1, 1, 100))
	if err != nil {
		t.Fatal(err)
	}
	// Retire the match so the first batch's output stops being active.
	deleteCmd := upsert(domain.Left, 1, 2, 100)
	deleteCmd.RequestID = "req-delete"
	deleteCmd.Kind = domain.Delete
	deleteCmd.Payload = nil
	retire, err := rt.Ingest(deleteCmd)
	if err != nil || len(retire.Events) != 1 {
		t.Fatalf("retire batch: %+v err=%v", retire, err)
	}
	sink := rt.OpenConsumer("sink")
	_ = rt.Ack("sink", sink.Generation, first.ID)
	report, err := rt.Reclaim()
	if err != nil || report.HighWater != first.ID {
		t.Fatalf("first batch not reclaimed: %+v err=%v", report, err)
	}

	reopened, err := Open(config, func() time.Time { return time.Unix(0, 100) })
	if err != nil {
		t.Fatal(err)
	}
	if reopened.ReclaimedThrough() != first.ID {
		t.Fatalf("high water %d want %d", reopened.ReclaimedThrough(), first.ID)
	}
	if len(reopened.CompactUnits()) != 1 {
		t.Fatalf("compact units: %+v", reopened.CompactUnits())
	}
	// The retire batch never compacted (consumer only acked batch 1): still
	// fully present as the live tail.
	poll := reopened.OpenConsumer("catchup")
	batches, err := reopened.Poll("catchup", poll.Generation, 0, 10)
	if err != nil || len(batches) != 1 || batches[0].ID != retire.ID {
		t.Fatalf("live tail lost across log-only reopen: %+v err=%v", batches, err)
	}
}
