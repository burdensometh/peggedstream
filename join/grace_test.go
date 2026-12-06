package join_test

import (
	"testing"

	"peggedstream/domain"
	"peggedstream/frontier"
	"peggedstream/join"
	"peggedstream/temporal"
)

func graceWindow() domain.Window {
	return domain.Window{Before: 10, After: 10, LowerInclusive: true, UpperInclusive: true}
}

func graceEngine(t *testing.T, graceNanos int64) (*join.Engine, *frontier.Tracker) {
	t.Helper()
	idx := temporal.NewIndex()
	f := frontier.NewTracker()
	e, err := join.New(graceWindow(), "grace-contract", idx, f, graceNanos)
	if err != nil {
		t.Fatal(err)
	}
	return e, f
}

func graceRecord(side domain.Side, sequence uint64, event int64) domain.Record {
	return domain.Record{
		ID:        domain.RecordID{Side: side, Source: string(side), Partition: "p0", Sequence: sequence},
		Key:       "k",
		EventTime: event,
		Version:   1,
		Payload:   map[string]string{"v": "x"},
	}
}

func findOutput(t *testing.T, e *join.Engine, id string) (domain.Output, bool) {
	t.Helper()
	for _, out := range e.Outputs() {
		if out.ID == id {
			return out, true
		}
	}
	return domain.Output{}, false
}

func countKinds(e *join.Engine) (matches, unmatched, retracts int) {
	for _, out := range e.Outputs() {
		switch out.Kind {
		case domain.MatchOutput:
			matches++
		case domain.UnmatchedOutput:
			unmatched++
		case domain.RetractOutput:
			retracts++
		}
	}
	return
}

// sealLeftUnmatched drives a left record through the right frontier proof and
// returns the published unmatched output. Clock values are nanoseconds.
func sealLeftUnmatched(t *testing.T, e *join.Engine, f *frontier.Tracker, sealAt, grace int64) domain.Output {
	t.Helper()
	if _, err := e.Apply(graceRecord(domain.Left, 1, 100), sealAt-100); err != nil {
		t.Fatal(err)
	}
	if err := f.Register(domain.Right, "right", "p0", 1, 109); err != nil {
		t.Fatal(err)
	}
	if out := e.SealEligible(sealAt - 10); len(out) != 0 {
		t.Fatalf("sealed before boundary: %+v", out)
	}
	if err := f.Advance(domain.Right, "right", "p0", 1, 111); err != nil {
		t.Fatal(err)
	}
	out := e.SealEligible(sealAt)
	if len(out) != 1 || out[0].Kind != domain.UnmatchedOutput {
		t.Fatalf("expected one unmatched, got %+v", out)
	}
	u := out[0]
	if u.SealedAt != sealAt || u.GraceDeadline != sealAt+grace {
		t.Fatalf("grace stamp mismatch sealedAt=%d deadline=%d want %d/%d", u.SealedAt, u.GraceDeadline, sealAt, sealAt+grace)
	}
	return u
}

func TestGraceLateRightRevokesUnmatchedAndMatchesInOneApply(t *testing.T) {
	const grace int64 = 100
	e, f := graceEngine(t, grace)
	u := sealLeftUnmatched(t, e, f, 300, grace)

	late := graceRecord(domain.Right, 1, 108)
	outputs, err := e.Apply(late, 380) // 300 + 100 == 400 deadline; 380 inside
	if err != nil {
		t.Fatal(err)
	}
	if len(outputs) != 2 {
		t.Fatalf("expected retraction then match in one apply, got %+v", outputs)
	}
	if outputs[0].Kind != domain.RetractOutput || outputs[0].Retracts != u.ID || outputs[0].Cause != join.CauseLateGraceRevoke {
		t.Fatalf("first event must retract sealed unmatched: %+v", outputs[0])
	}
	if outputs[1].Kind != domain.MatchOutput {
		t.Fatalf("second event must be the real match: %+v", outputs[1])
	}
	leftRef := domain.Ref(graceRecord(domain.Left, 1, 100))
	rightRef := domain.Ref(late)
	wantMatchID := domain.StableOutputID(domain.MatchOutput, &leftRef, &rightRef, "grace-contract")
	if outputs[1].ID != wantMatchID {
		t.Fatalf("match identity %s want %s", outputs[1].ID, wantMatchID)
	}

	if _, ok := findOutput(t, e, u.ID); ok {
		t.Fatal("sealed unmatched still visible after grace revocation")
	}
	if got, ok := findOutput(t, e, outputs[0].ID); !ok || got.Retracts != u.ID {
		t.Fatalf("grace retraction not retained: %+v ok=%v", got, ok)
	}
	if _, ok := findOutput(t, e, wantMatchID); !ok {
		t.Fatal("real match not active")
	}
	if rej := e.Rejections(); len(rej) != 0 {
		t.Fatalf("within-grace arrival must not be rejected: %+v", rej)
	}
	matches, unmatched, retracts := countKinds(e)
	if matches != 1 || unmatched != 0 || retracts != 1 {
		t.Fatalf("counts match=%d unmatched=%d retracts=%d", matches, unmatched, retracts)
	}

	// Frontier keeps advancing: matched inputs must never be sealed again.
	if err := f.Advance(domain.Right, "right", "p0", 1, 9999); err != nil {
		t.Fatal(err)
	}
	if err := f.Register(domain.Left, "left", "p0", 1, 0); err != nil {
		t.Fatal(err)
	}
	if err := f.Advance(domain.Left, "left", "p0", 1, 9999); err != nil {
		t.Fatal(err)
	}
	if out := e.SealEligible(4000); len(out) != 0 {
		t.Fatalf("matched inputs re-sealed after frontier advance: %+v", out)
	}
	matches2, unmatched2, retracts2 := countKinds(e)
	if matches2 != 1 || unmatched2 != 0 || retracts2 != 1 {
		t.Fatalf("counts changed after frontier advance: %d/%d/%d", matches2, unmatched2, retracts2)
	}
}

func TestGraceDeadlineBoundaryIsInclusive(t *testing.T) {
	e, f := graceEngine(t, 50)
	u := sealLeftUnmatched(t, e, f, 300, 50) // deadline 350
	outputs, err := e.Apply(graceRecord(domain.Right, 1, 108), 350)
	if err != nil {
		t.Fatal(err)
	}
	if len(outputs) != 2 || outputs[0].Kind != domain.RetractOutput || outputs[0].Retracts != u.ID || outputs[1].Kind != domain.MatchOutput {
		t.Fatalf("arrival exactly at deadline must be accepted: %+v", outputs)
	}
}

func TestGraceExpiredKeepsSealAndRecordsRejection(t *testing.T) {
	const grace int64 = 50
	e, f := graceEngine(t, grace)
	u := sealLeftUnmatched(t, e, f, 300, grace) // deadline 350

	late := graceRecord(domain.Right, 1, 108)
	outputs, err := e.Apply(late, 351)
	if err != nil {
		t.Fatal(err)
	}
	if len(outputs) != 0 {
		t.Fatalf("expired late arrival must emit no join outputs, got %+v", outputs)
	}
	if active, ok := findOutput(t, e, u.ID); !ok || active.Kind != domain.UnmatchedOutput {
		t.Fatalf("sealed conclusion must remain active: %+v ok=%v", active, ok)
	}
	if matches, unmatched, retracts := countKinds(e); matches != 0 || unmatched != 1 || retracts != 0 {
		t.Fatalf("unexpected counts after expiry: match=%d unmatched=%d retract=%d", matches, unmatched, retracts)
	}
	rej := e.Rejections()
	if len(rej) != 1 {
		t.Fatalf("expected one rejection, got %+v", rej)
	}
	r := rej[0]
	if r.Reason != domain.ReasonGraceExpired {
		t.Fatalf("unexpected reason %q", r.Reason)
	}
	if r.SealedOutput != u.ID || r.Deadline != 350 || r.At != 351 {
		t.Fatalf("rejection fields wrong: %+v", r)
	}
	wantLate := domain.Ref(late)
	if r.LateRef != wantLate {
		t.Fatalf("late ref %+v want %+v", r.LateRef, wantLate)
	}
	if r.SealedRef == nil || u.Left == nil || *r.SealedRef != *u.Left {
		t.Fatalf("sealed ref not recorded: rejection=%+v sealed=%+v", r.SealedRef, u.Left)
	}
	// The adjudicated late record must not linger in pending to be sealed
	// into a contradictory second unmatched.
	if snap := e.Snapshot(); len(snap.Pending) != 0 {
		t.Fatalf("expired late record entered pending: %+v", snap.Pending)
	}
	// Rejection identity is deterministic for the same attempt.
	wantID := domain.StableRejectionID(u.ID, wantLate, domain.ReasonGraceExpired)
	if r.ID != wantID {
		t.Fatalf("rejection id %s want %s", r.ID, wantID)
	}
}

func TestGraceWorksForSealedRightAndLateLeft(t *testing.T) {
	const grace int64 = 100
	e, f := graceEngine(t, grace)
	if _, err := e.Apply(graceRecord(domain.Right, 1, 108), 100); err != nil {
		t.Fatal(err)
	}
	if err := f.Register(domain.Left, "left", "p0", 1, 100); err != nil {
		t.Fatal(err)
	}
	if out := e.SealEligible(200); len(out) != 0 {
		t.Fatalf("sealed early %+v", out)
	}
	if err := f.Advance(domain.Left, "left", "p0", 1, 119); err != nil { // 108+Before(10)=118
		t.Fatal(err)
	}
	sealed := e.SealEligible(300)
	if len(sealed) != 1 || sealed[0].Kind != domain.UnmatchedOutput || sealed[0].Right == nil {
		t.Fatalf("expected sealed right unmatched: %+v", sealed)
	}
	u := sealed[0]
	outputs, err := e.Apply(graceRecord(domain.Left, 1, 100), 350) // deadline 400
	if err != nil {
		t.Fatal(err)
	}
	if len(outputs) != 2 || outputs[0].Kind != domain.RetractOutput || outputs[0].Retracts != u.ID || outputs[1].Kind != domain.MatchOutput {
		t.Fatalf("symmetric grace revocation failed: %+v", outputs)
	}
	if outputs[1].Left == nil || outputs[1].Right == nil || outputs[1].Right.String() != u.Right.String() {
		t.Fatalf("match refs wrong: %+v", outputs[1])
	}
	if len(e.Rejections()) != 0 {
		t.Fatal("symmetric within-grace case produced rejection")
	}
}

// TestGraceLatePeerRevokesMultipleSealedUnmatchedInOneBatch covers a
// many-to-many join: one late right matches two sealed left rows and revokes
// both unmatched outputs plus emits both matches in a single Apply.
func TestGraceLatePeerRevokesMultipleSealedUnmatchedInOneBatch(t *testing.T) {
	e, f := graceEngine(t, 1000)
	for _, l := range []struct {
		seq   uint64
		event int64
	}{{1, 100}, {2, 105}} {
		if _, err := e.Apply(graceRecord(domain.Left, l.seq, l.event), 10); err != nil {
			t.Fatal(err)
		}
	}
	if err := f.Register(domain.Right, "right", "p0", 1, 0); err != nil {
		t.Fatal(err)
	}
	if err := f.Advance(domain.Right, "right", "p0", 1, 116); err != nil { // past both boundaries 110/115
		t.Fatal(err)
	}
	sealed := e.SealEligible(200)
	if len(sealed) != 2 {
		t.Fatalf("expected two sealed unmatched, got %+v", sealed)
	}
	outputs, err := e.Apply(graceRecord(domain.Right, 1, 108), 300) // deadline 1200
	if err != nil {
		t.Fatal(err)
	}
	if len(outputs) != 4 {
		t.Fatalf("want retract+match per sealed row, got %d outputs: %+v", len(outputs), outputs)
	}
	retracts, matches := 0, 0
	for _, out := range outputs {
		switch out.Kind {
		case domain.RetractOutput:
			retracts++
			if out.Cause != join.CauseLateGraceRevoke {
				t.Fatalf("unexpected retract cause %q", out.Cause)
			}
		case domain.MatchOutput:
			matches++
		}
	}
	if retracts != 2 || matches != 2 {
		t.Fatalf("batch counts retracts=%d matches=%d", retracts, matches)
	}
	m, u, r := countKinds(e)
	if m != 2 || u != 0 || r != 2 {
		t.Fatalf("final counts match=%d unmatched=%d retract=%d", m, u, r)
	}
	if len(e.Rejections()) != 0 {
		t.Fatalf("unexpected rejections: %+v", e.Rejections())
	}
}

// TestGracePerCandidateBoundaryIsIndependent verifies that in a single Apply
// one candidate pair can be revoked inside grace while another candidate's
// sealed unmatched is past its deadline and stays.
func TestGracePerCandidateBoundaryIsIndependent(t *testing.T) {
	e, f := graceEngine(t, 100)
	u1 := sealLeftUnmatched(t, e, f, 300, 100) // L1@100 sealed at 300 -> deadline 400
	if _, err := e.Apply(graceRecord(domain.Left, 2, 105), 450); err != nil {
		t.Fatal(err)
	}
	if err := f.Advance(domain.Right, "right", "p0", 1, 116); err != nil { // past L2 boundary 115
		t.Fatal(err)
	}
	sealed2 := e.SealEligible(500)
	if len(sealed2) != 1 || sealed2[0].ID == u1.ID {
		t.Fatalf("expected only L2 newly sealed: %+v", sealed2)
	}
	u2 := sealed2[0]
	if u2.GraceDeadline != 600 {
		t.Fatalf("u2 deadline %d want 600", u2.GraceDeadline)
	}
	// Arrival at 550: u1 (deadline 400) is expired; u2 (deadline 600) is live.
	outputs, err := e.Apply(graceRecord(domain.Right, 1, 108), 550)
	if err != nil {
		t.Fatal(err)
	}
	// Candidate order is by event time: L1@100 first -> rejection only;
	// L2@105 second -> retraction + match.
	if len(outputs) != 2 || outputs[0].Kind != domain.RetractOutput || outputs[0].Retracts != u2.ID || outputs[1].Kind != domain.MatchOutput {
		t.Fatalf("expected u2 revoke+match only: %+v", outputs)
	}
	rej := e.Rejections()
	if len(rej) != 1 || rej[0].SealedOutput != u1.ID || rej[0].Deadline != 400 {
		t.Fatalf("expected one rejection against u1: %+v", rej)
	}
	if active, ok := findOutput(t, e, u1.ID); !ok || active.Kind != domain.UnmatchedOutput {
		t.Fatalf("expired u1 must remain sealed: %+v ok=%v", active, ok)
	}
	if _, ok := findOutput(t, e, u2.ID); ok {
		t.Fatal("live u2 must have been revoked")
	}
}

// TestGraceDeadlineSurvivesSnapshotRestore models checkpoint recovery: the
// deadline carried by the restored unmatched must still govern arrivals after
// restore time; it must not be recomputed from the restore instant.
func TestGraceDeadlineSurvivesSnapshotRestore(t *testing.T) {
	const grace int64 = 50
	idx := temporal.NewIndex()
	f := frontier.NewTracker()
	window := graceWindow()
	e, err := join.New(window, "restore-contract", idx, f, grace)
	if err != nil {
		t.Fatal(err)
	}
	u := sealLeftUnmatched(t, e, f, 300, grace) // deadline 350
	snap := e.Snapshot()

	restored, err := join.New(window, "restore-contract", idx, f, grace)
	if err != nil {
		t.Fatal(err)
	}
	restored.Restore(snap)
	if got, ok := findOutput(t, restored, u.ID); !ok || got.GraceDeadline != 350 || got.SealedAt != 300 {
		t.Fatalf("deadline not restored: %+v ok=%v", got, ok)
	}
	// Restore happens at processing instant 900 in the test clock; the
	// original deadline 350 is already past, so the late peer is refused.
	outputs, err := restored.Apply(graceRecord(domain.Right, 1, 108), 900)
	if err != nil {
		t.Fatal(err)
	}
	if len(outputs) != 0 {
		t.Fatalf("restored engine revoked past deadline: %+v", outputs)
	}
	rej := restored.Rejections()
	if len(rej) != 1 || rej[0].SealedOutput != u.ID || rej[0].Deadline != 350 {
		t.Fatalf("restored rejection wrong: %+v", rej)
	}
	// The rejection registry itself round-trips without duplication.
	e2, err := join.New(window, "restore-contract", idx, f, grace)
	if err != nil {
		t.Fatal(err)
	}
	e2.Restore(restored.Snapshot())
	if got := e2.Rejections(); len(got) != 1 || got[0].ID != rej[0].ID {
		t.Fatalf("rejection did not round-trip idempotently: %+v", got)
	}
}
