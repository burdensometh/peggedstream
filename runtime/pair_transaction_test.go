package runtime_test

import (
	"encoding/json"
	"errors"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"peggedstream/domain"
	"peggedstream/frontier"
	"peggedstream/ingest"
	"peggedstream/publish"
	"peggedstream/replay"
	"peggedstream/runtime"
)

type ps14Env struct {
	dir   string
	now   time.Time
	clock func() time.Time
	cfg   runtime.Config
}

func ps14NewEnv(t *testing.T) *ps14Env {
	t.Helper()
	env := &ps14Env{dir: filepath.Join(t.TempDir(), "data"), now: time.Unix(0, 1_000_000)}
	env.clock = func() time.Time { return env.now }
	env.cfg = runtime.Config{
		DataDir:  env.dir,
		Contract: "ps14-pair-contract",
		Window:   domain.Window{Before: 30, After: 30, LowerInclusive: true, UpperInclusive: true},
	}
	return env
}

func (e *ps14Env) open(t *testing.T) *runtime.Runtime {
	t.Helper()
	rt, err := runtime.Open(e.cfg, e.clock)
	if err != nil {
		t.Fatalf("runtime.Open: %v", err)
	}
	return rt
}

func (e *ps14Env) advance(d time.Duration) { e.now = e.now.Add(d) }

// ps14Pair builds a canonical left/right pair on the orders/payments p0
// partitions. Inner request ids are set on purpose: the pair digest must
// ignore them.
func ps14Pair(request string, lSeq, rSeq uint64, lTime, rTime int64) domain.PairCommand {
	return domain.PairCommand{
		RequestID: request,
		Left: domain.Command{
			RequestID: "inner-" + request + "-left", Kind: domain.Upsert,
			ID:  domain.RecordID{Side: domain.Left, Source: "orders", Partition: "p0", Sequence: lSeq},
			Key: "acct-7", EventTime: lTime, Version: 1,
			Payload: map[string]string{"order": request + "-order"},
		},
		Right: domain.Command{
			RequestID: "inner-" + request + "-right", Kind: domain.Upsert,
			ID:  domain.RecordID{Side: domain.Right, Source: "payments", Partition: "p0", Sequence: rSeq},
			Key: "acct-7", EventTime: rTime, Version: 1,
			Payload: map[string]string{"payment": request + "-payment"},
		},
	}
}

func ps14CountMatches(t *testing.T, rt *runtime.Runtime) int {
	t.Helper()
	count := 0
	for _, out := range rt.Outputs() {
		if out.Kind == domain.MatchOutput {
			count++
		}
	}
	return count
}

func ps14PollAll(t *testing.T, rt *runtime.Runtime, name string) []publish.Batch {
	t.Helper()
	consumer := rt.OpenConsumer(name)
	batches, err := rt.Poll(name, consumer.Generation, 0, 1000)
	if err != nil {
		t.Fatalf("poll: %v", err)
	}
	return batches
}

func ps14WALFrames(t *testing.T, dir string) []replay.Frame {
	t.Helper()
	wal, err := replay.OpenWAL(filepath.Join(dir, "input.wal"))
	if err != nil {
		t.Fatalf("open WAL: %v", err)
	}
	frames, err := wal.ReadAll()
	if err != nil {
		t.Fatalf("read WAL: %v", err)
	}
	return frames
}

func TestPS14IngestPairCommitsOneBatchWithThePairMatch(t *testing.T) {
	env := ps14NewEnv(t)
	rt := env.open(t)

	pair := ps14Pair("pair-1", 1, 1, 100, 108)
	batch, err := rt.IngestPair(pair)
	if err != nil {
		t.Fatalf("IngestPair: %v", err)
	}
	if batch.ID != 1 || len(batch.Events) != 1 {
		t.Fatalf("pair batch=%+v", batch)
	}
	match := batch.Events[0]
	if match.Kind != domain.MatchOutput || match.Left == nil || match.Right == nil {
		t.Fatalf("unexpected event %+v", match)
	}
	if match.Left.ID.Side != domain.Left || match.Left.ID.Sequence != 1 || match.Left.Version != 1 {
		t.Fatalf("left ref wrong: %+v", match.Left)
	}
	if match.Right.ID.Side != domain.Right || match.Right.ID.Sequence != 1 || match.Right.Version != 1 {
		t.Fatalf("right ref wrong: %+v", match.Right)
	}
	if want := domain.StableOutputID(domain.MatchOutput, match.Left, match.Right, env.cfg.Contract); match.ID != want {
		t.Fatalf("match id %s != stable %s", match.ID, want)
	}
	if got := ps14CountMatches(t, rt); got != 1 {
		t.Fatalf("active matches=%d, want 1; outputs=%+v", got, rt.Outputs())
	}
	// Evidence connects both facts to the one produced match.
	for _, ref := range []domain.RecordRef{*match.Left, *match.Right} {
		edges := rt.Evidence(ref.String())
		produced := 0
		for _, edge := range edges {
			if edge.Kind == "produced" && edge.To == match.ID {
				produced++
			}
		}
		if produced != 1 {
			t.Fatalf("evidence for %s: %+v", ref.String(), edges)
		}
	}
	batches := ps14PollAll(t, rt, "sink")
	if len(batches) != 1 || batches[0].ID != 1 || len(batches[0].Events) != 1 {
		t.Fatalf("consumer batches=%+v", batches)
	}
}

func TestPS14IngestPairFailureChangesNoDurableOrLiveState(t *testing.T) {
	env := ps14NewEnv(t)
	rt := env.open(t)

	// Headline failure: left is valid, right has a sequence gap.
	bad := ps14Pair("pair-bad-seq", 1, 9, 100, 108)
	if _, err := rt.IngestPair(bad); !errors.Is(err, ingest.ErrSequenceGap) {
		t.Fatalf("expected sequence gap, got %v", err)
	}
	if frames := ps14WALFrames(t, env.dir); len(frames) != 0 {
		t.Fatalf("failed pair wrote WAL frames: %+v", frames)
	}
	if outputs := rt.Outputs(); len(outputs) != 0 {
		t.Fatalf("failed pair produced outputs: %+v", outputs)
	}
	if batches := ps14PollAll(t, rt, "probe"); len(batches) != 0 {
		t.Fatalf("failed pair published batches: %+v", batches)
	}

	// The failed attempt must not have advanced either partition: the same
	// facts with a corrected right sequence commit as a pair and match.
	good := ps14Pair("pair-good", 1, 1, 100, 108)
	batch, err := rt.IngestPair(good)
	if err != nil {
		t.Fatalf("corrected pair after atomic failure: %v", err)
	}
	if len(batch.Events) != 1 || batch.Events[0].Kind != domain.MatchOutput {
		t.Fatalf("corrected pair batch=%+v", batch)
	}

	// Version-error path on independent partitions: seed right v1 alone,
	// then a pair whose right demands v3 for the same record.
	seedRight := domain.Command{
		RequestID: "seed-right-v1", Kind: domain.Upsert,
		ID:  domain.RecordID{Side: domain.Right, Source: "paymentsv", Partition: "v", Sequence: 1},
		Key: "acct-7", EventTime: 208, Version: 1,
		Payload: map[string]string{"payment": "seed"},
	}
	if _, err = rt.Ingest(seedRight); err != nil {
		t.Fatal(err)
	}
	versionBad := domain.PairCommand{
		RequestID: "pair-bad-ver",
		Left: domain.Command{Kind: domain.Upsert,
			ID:  domain.RecordID{Side: domain.Left, Source: "ordersv", Partition: "v", Sequence: 1},
			Key: "acct-7", EventTime: 200, Version: 1,
			Payload: map[string]string{"order": "left-fresh"}},
		Right: domain.Command{Kind: domain.Upsert,
			ID:  domain.RecordID{Side: domain.Right, Source: "paymentsv", Partition: "v", Sequence: 1},
			Key: "acct-7", EventTime: 208, Version: 3,
			Payload: map[string]string{"payment": "right-v3"}},
	}
	if _, err = rt.IngestPair(versionBad); !errors.Is(err, ingest.ErrVersionGap) {
		t.Fatalf("expected version gap, got %v", err)
	}
	frames := ps14WALFrames(t, env.dir)
	if len(frames) != 2 { // good pair frame + standalone seed command
		kinds := make([]string, 0, len(frames))
		for _, f := range frames {
			kinds = append(kinds, f.Kind)
		}
		t.Fatalf("WAL frames after version failure=%d kinds=%v", len(frames), kinds)
	}
	for _, f := range frames {
		if f.Kind != "pair" {
			continue
		}
		var p domain.PairCommand
		if err := json.Unmarshal(f.Data, &p); err != nil {
			t.Fatal(err)
		}
		if p.RequestID == "pair-bad-ver" {
			t.Fatal("failed version pair was persisted")
		}
	}
	// The legitimate right v2 amendment still goes through standalone ingest.
	rightV2 := seedRight
	rightV2.RequestID = "seed-right-v2"
	rightV2.Version = 2
	rightV2.Payload = map[string]string{"payment": "seed-amended"}
	if _, err = rt.Ingest(rightV2); err != nil {
		t.Fatalf("standalone right v2 rejected after failed pair: %v", err)
	}
}

func TestPS14PairRequestIdentityAndCrashReplay(t *testing.T) {
	env := ps14NewEnv(t)
	rt := env.open(t)

	pair := ps14Pair("pair-replay", 1, 1, 100, 108)
	batch, err := rt.IngestPair(pair)
	if err != nil {
		t.Fatal(err)
	}
	if batch.ID != 1 || len(batch.Events) != 1 {
		t.Fatalf("initial batch=%+v", batch)
	}

	// In-process exact retry is idempotent and writes nothing new.
	retry, err := rt.IngestPair(pair)
	if err != nil || retry.ID != 0 {
		t.Fatalf("exact retry batch=%+v err=%v", retry, err)
	}
	// Cosmetic inner request ids do not change the pair digest.
	cosmetic := pair
	cosmetic.Left.RequestID = "changed-inner-left"
	cosmetic.Right.RequestID = "changed-inner-right"
	if _, err = rt.IngestPair(cosmetic); err != nil {
		t.Fatalf("cosmetic inner ids should not change identity: %v", err)
	}
	if batches := ps14PollAll(t, rt, "sink"); len(batches) != 1 {
		t.Fatalf("retries created batches: %+v", batches)
	}

	// Same request id, different content must be rejected.
	changed := pair
	changed.Right.Payload = map[string]string{"payment": "tampered"}
	if _, err = rt.IngestPair(changed); !errors.Is(err, ingest.ErrRequestReuse) {
		t.Fatalf("expected request reuse, got %v", err)
	}

	// Crash + reopen without a checkpoint: the single pair frame replays into
	// exactly one pair of facts and one batch of matches.
	rt2 := env.open(t)
	if got := ps14CountMatches(t, rt2); got != 1 {
		t.Fatalf("after reopen matches=%d outputs=%+v", got, rt2.Outputs())
	}
	batches := ps14PollAll(t, rt2, "sink")
	if len(batches) != 1 || len(batches[0].Events) != 1 {
		t.Fatalf("replayed batches=%+v", batches)
	}
	// The request binding survived replay: tampered content still rejected,
	// exact pair still a duplicate.
	if _, err = rt2.IngestPair(changed); !errors.Is(err, ingest.ErrRequestReuse) {
		t.Fatalf("reopen reuse check err=%v", err)
	}
	if _, err = rt2.IngestPair(pair); err != nil {
		t.Fatalf("reopen exact retry: %v", err)
	}

	// A second reopen replays again but reconciles durable output ids, so no
	// duplicate batch is ever produced.
	rt3 := env.open(t)
	if got := ps14CountMatches(t, rt3); got != 1 {
		t.Fatalf("second reopen matches=%d", got)
	}
	if batches := ps14PollAll(t, rt3, "sink"); len(batches) != 1 {
		t.Fatalf("duplicate replay produced batches=%+v", batches)
	}
}

func TestPS14LonePairWALFrameReplaysAsOnePairAndOneBatch(t *testing.T) {
	env := ps14NewEnv(t)
	// Simulate a crash after the pair commit frame was fsynced but before the
	// in-memory pipeline published anything: write the frame directly.
	wal, err := replay.OpenWAL(filepath.Join(env.dir, "input.wal"))
	if err != nil {
		t.Fatal(err)
	}
	pair := ps14Pair("pair-lone", 1, 1, 100, 108)
	if _, err = wal.Append("pair", env.now.UnixNano(), pair); err != nil {
		t.Fatal(err)
	}

	rt := env.open(t)
	if got := ps14CountMatches(t, rt); got != 1 {
		t.Fatalf("lone frame replay matches=%d outputs=%+v", got, rt.Outputs())
	}
	batches := ps14PollAll(t, rt, "sink")
	if len(batches) != 1 || batches[0].ID != 1 || len(batches[0].Events) != 1 {
		t.Fatalf("lone frame replay batches=%+v", batches)
	}
	match := batches[0].Events[0]
	if match.Left == nil || match.Right == nil ||
		match.Left.ID.Source != "orders" || match.Right.ID.Source != "payments" {
		t.Fatalf("replayed match does not reference the pair facts: %+v", match)
	}
}

func TestPS14PairCheckpointRecoveryReplaysOnlyTail(t *testing.T) {
	env := ps14NewEnv(t)
	rt := env.open(t)

	pair1 := ps14Pair("pair-cp-1", 1, 1, 100, 108)
	if _, err := rt.IngestPair(pair1); err != nil {
		t.Fatal(err)
	}
	if path, err := rt.Checkpoint(); err != nil || path == "" {
		t.Fatalf("checkpoint path=%q err=%v", path, err)
	}

	env.advance(time.Second)
	pair2 := ps14Pair("pair-cp-2", 2, 2, 200, 208)
	if _, err := rt.IngestPair(pair2); err != nil {
		t.Fatal(err)
	}

	// Reopen: checkpoint covers pair1; only the pair2 WAL tail is replayed.
	rt2 := env.open(t)
	if got := ps14CountMatches(t, rt2); got != 2 {
		t.Fatalf("checkpoint recovery matches=%d outputs=%+v", got, rt2.Outputs())
	}
	batches := ps14PollAll(t, rt2, "sink")
	if len(batches) != 2 {
		t.Fatalf("checkpoint recovery batches=%+v", batches)
	}
	if batches[0].ID != 1 || batches[1].ID != 2 {
		t.Fatalf("batch ids=%d,%d", batches[0].ID, batches[1].ID)
	}
	// The tail pair's request binding was rebuilt by replay.
	changed := pair2
	changed.Left.Payload = map[string]string{"order": "tampered"}
	if _, err := rt2.IngestPair(changed); !errors.Is(err, ingest.ErrRequestReuse) {
		t.Fatalf("tail pair binding after checkpoint recovery: %v", err)
	}
}

func TestPS14SingleSideIngestStillAdvancesAlongsidePairs(t *testing.T) {
	env := ps14NewEnv(t)
	rt := env.open(t)

	// Ordinary single-side right first: pending, no batch.
	singleRight := domain.Command{
		RequestID: "single-r1", Kind: domain.Upsert,
		ID:  domain.RecordID{Side: domain.Right, Source: "payments", Partition: "p0", Sequence: 1},
		Key: "k", EventTime: 108, Version: 1,
		Payload: map[string]string{"payment": "p1"},
	}
	if batch, err := rt.Ingest(singleRight); err != nil || batch.ID != 0 {
		t.Fatalf("single right batch=%+v err=%v", batch, err)
	}
	// Ordinary single-side left completes the match: one batch.
	singleLeft := domain.Command{
		RequestID: "single-l1", Kind: domain.Upsert,
		ID:  domain.RecordID{Side: domain.Left, Source: "orders", Partition: "p0", Sequence: 1},
		Key: "k", EventTime: 100, Version: 1,
		Payload: map[string]string{"order": "o1"},
	}
	singleBatch, err := rt.Ingest(singleLeft)
	if err != nil || len(singleBatch.Events) != 1 || singleBatch.Events[0].Kind != domain.MatchOutput {
		t.Fatalf("single left batch=%+v err=%v", singleBatch, err)
	}

	// A pair on independent partitions commits one more batch.
	pair := domain.PairCommand{
		RequestID: "pair-mix",
		Left:      domain.Command{Kind: domain.Upsert, ID: domain.RecordID{Side: domain.Left, Source: "orders2", Partition: "q", Sequence: 1}, Key: "k2", EventTime: 200, Version: 1},
		Right:     domain.Command{Kind: domain.Upsert, ID: domain.RecordID{Side: domain.Right, Source: "payments2", Partition: "q", Sequence: 1}, Key: "k2", EventTime: 205, Version: 1},
	}
	pairBatch, err := rt.IngestPair(pair)
	if err != nil || len(pairBatch.Events) != 1 {
		t.Fatalf("mixed pair batch=%+v err=%v", pairBatch, err)
	}

	if got := ps14CountMatches(t, rt); got != 2 {
		t.Fatalf("matches=%d want 2: %+v", got, rt.Outputs())
	}
	batches := ps14PollAll(t, rt, "sink")
	if len(batches) != 2 || batches[0].ID != 1 || batches[1].ID != 2 {
		t.Fatalf("expected two durable batches, got %+v", batches)
	}

	// A failed pair on a fresh partition must not block ordinary single input.
	badPair := domain.PairCommand{
		RequestID: "pair-blocked",
		Left:      domain.Command{Kind: domain.Upsert, ID: domain.RecordID{Side: domain.Left, Source: "zl", Partition: "z", Sequence: 1}, Key: "zk", EventTime: 1, Version: 1},
		Right:     domain.Command{Kind: domain.Upsert, ID: domain.RecordID{Side: domain.Right, Source: "zr", Partition: "z", Sequence: 7}, Key: "zk", EventTime: 2, Version: 1},
	}
	if _, err = rt.IngestPair(badPair); !errors.Is(err, ingest.ErrSequenceGap) {
		t.Fatalf("bad pair err=%v", err)
	}
	lone := domain.Command{
		RequestID: "lone-z", Kind: domain.Upsert,
		ID:  domain.RecordID{Side: domain.Left, Source: "zl", Partition: "z", Sequence: 1},
		Key: "zk", EventTime: 1, Version: 1,
	}
	if _, err = rt.Ingest(lone); err != nil {
		t.Fatalf("single ingest after failed pair blocked: %v", err)
	}
}

func TestPS14PairDoesNotPerturbFrontierTracker(t *testing.T) {
	env := ps14NewEnv(t)
	rt := env.open(t)

	regL := runtime.FrontierCommand{Action: "register", Side: domain.Left, Source: "orders", Partition: "p0", Generation: 1, Position: 0}
	regR := runtime.FrontierCommand{Action: "register", Side: domain.Right, Source: "payments", Partition: "p0", Generation: 1, Position: 0}
	if _, err := rt.ApplyFrontier(regL); err != nil {
		t.Fatal(err)
	}
	if _, err := rt.ApplyFrontier(regR); err != nil {
		t.Fatal(err)
	}
	advR := runtime.FrontierCommand{Action: "advance", Side: domain.Right, Source: "payments", Partition: "p0", Generation: 1, Position: 200}
	if _, err := rt.ApplyFrontier(advR); err != nil {
		t.Fatal(err)
	}

	pair := ps14Pair("pair-frontier", 1, 1, 100, 108)
	batch, err := rt.IngestPair(pair)
	if err != nil {
		t.Fatal(err)
	}
	if len(batch.Events) != 1 || batch.Events[0].Kind != domain.MatchOutput {
		t.Fatalf("pair match under advanced frontier: %+v", batch)
	}

	// A failed pair never touches the tracker: a stale-generation advance is
	// still fenced by the frontier's own generation check.
	bad := ps14Pair("pair-frontier-bad", 2, 9, 300, 308)
	if _, err = rt.IngestPair(bad); !errors.Is(err, ingest.ErrSequenceGap) {
		t.Fatalf("expected pair sequence failure, got %v", err)
	}
	stale := runtime.FrontierCommand{Action: "advance", Side: domain.Right, Source: "payments", Partition: "p0", Generation: 2, Position: 210}
	if _, err = rt.ApplyFrontier(stale); !errors.Is(err, frontier.ErrStaleGeneration) {
		t.Fatalf("stale frontier advance err=%v, want ErrStaleGeneration", err)
	}
	// The current generation still advances and seals nothing unexpected for
	// the already-matched pair (the pair's outputs are matches, not pending).
	okAdvance := runtime.FrontierCommand{Action: "advance", Side: domain.Right, Source: "payments", Partition: "p0", Generation: 1, Position: 210}
	if _, err = rt.ApplyFrontier(okAdvance); err != nil {
		t.Fatalf("current generation advance after pair: %v", err)
	}
}

func TestPS14PairIndexImmutabilityFailureIsAtomicAndRecoverable(t *testing.T) {
	env := ps14NewEnv(t)
	rt := env.open(t)

	// Seed one left record at v1 with key "k" and event time 100.
	seed := domain.Command{
		RequestID: "imm-seed", Kind: domain.Upsert,
		ID:  domain.RecordID{Side: domain.Left, Source: "imm", Partition: "p", Sequence: 1},
		Key: "k", EventTime: 100, Version: 1,
		Payload: map[string]string{"order": "seed"},
	}
	if _, err := rt.Ingest(seed); err != nil {
		t.Fatal(err)
	}

	// A pair amends that record to v2 but changes the immutable join key.
	bad := domain.PairCommand{
		RequestID: "pair-immutable-violation",
		Left: domain.Command{Kind: domain.Upsert,
			ID: seed.ID, Key: "CHANGED-KEY", EventTime: seed.EventTime, Version: 2,
			Payload: map[string]string{"order": "v2"}},
		Right: domain.Command{Kind: domain.Upsert,
			ID:  domain.RecordID{Side: domain.Right, Source: "immr", Partition: "p", Sequence: 1},
			Key: "k", EventTime: 108, Version: 1},
	}
	_, err := rt.IngestPair(bad)
	if err == nil || !strings.Contains(err.Error(), "immutable") {
		t.Fatalf("expected immutability rejection, got %v", err)
	}
	// Only the seed command frame exists; the rejected pair was never durable.
	frames := ps14WALFrames(t, env.dir)
	if len(frames) != 1 || frames[0].Kind != "command" {
		t.Fatalf("WAL frames after immutability failure: %+v", frames)
	}
	// The runtime stays healthy: the same amendment with the original key now
	// commits as a pair together with the fresh right fact and produces a match.
	good := domain.PairCommand{
		RequestID: "pair-immutable-good",
		Left: domain.Command{Kind: domain.Upsert,
			ID: seed.ID, Key: seed.Key, EventTime: seed.EventTime, Version: 2,
			Payload: map[string]string{"order": "v2-correct"}},
		Right: domain.Command{Kind: domain.Upsert,
			ID:  domain.RecordID{Side: domain.Right, Source: "immr", Partition: "p", Sequence: 1},
			Key: "k", EventTime: 108, Version: 1},
	}
	batch, err := rt.IngestPair(good)
	if err != nil {
		t.Fatalf("valid amendment pair after preflight rejection: %v", err)
	}
	if len(batch.Events) != 1 || batch.Events[0].Kind != domain.MatchOutput {
		t.Fatalf("amendment pair batch=%+v", batch)
	}
}
