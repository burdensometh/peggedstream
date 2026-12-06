package server_test

import (
	"bytes"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"path/filepath"
	"testing"
	"time"

	"peggedstream/domain"
	"peggedstream/runtime"
	"peggedstream/server"
)

type httpClock struct{ now int64 }

func (c *httpClock) nowFn() func() time.Time {
	return func() time.Time { return time.Unix(0, c.now) }
}

func graceHTTPServer(t *testing.T, grace int64) (*httptest.Server, *httpClock) {
	t.Helper()
	clk := &httpClock{now: 100}
	rt, err := runtime.Open(runtime.Config{
		DataDir:  filepath.Join(t.TempDir(), "data"),
		Contract: "http-grace",
		Window:   domain.Window{Before: 10, After: 10, LowerInclusive: true, UpperInclusive: true},
		Grace:    grace,
	}, clk.nowFn())
	if err != nil {
		t.Fatal(err)
	}
	srv := httptest.NewServer(server.New(rt).Handler())
	t.Cleanup(srv.Close)
	return srv, clk
}

func httpPost(t *testing.T, srv *httptest.Server, path string, body any) (int, []byte) {
	t.Helper()
	raw, err := json.Marshal(body)
	if err != nil {
		t.Fatal(err)
	}
	resp, err := http.Post(srv.URL+path, "application/json", bytes.NewReader(raw))
	if err != nil {
		t.Fatal(err)
	}
	defer resp.Body.Close()
	var buf bytes.Buffer
	if _, err := buf.ReadFrom(resp.Body); err != nil {
		t.Fatal(err)
	}
	return resp.StatusCode, buf.Bytes()
}

func httpGetJSON(t *testing.T, srv *httptest.Server, path string, dst any) int {
	t.Helper()
	resp, err := http.Get(srv.URL + path)
	if err != nil {
		t.Fatal(err)
	}
	defer resp.Body.Close()
	if err := json.NewDecoder(resp.Body).Decode(dst); err != nil {
		t.Fatalf("decode %s: %v", path, err)
	}
	return resp.StatusCode
}

func httpGraceCommand(req, side, source string, seq uint64, event int64) domain.Command {
	return domain.Command{
		RequestID: req, Kind: domain.Upsert,
		ID:  domain.RecordID{Side: domain.Side(side), Source: source, Partition: "p", Sequence: seq},
		Key: "k", EventTime: event, Version: 1,
	}
}

func httpFrontier(action, side, source string, gen uint64, pos int64) runtime.FrontierCommand {
	return runtime.FrontierCommand{Action: action, Side: domain.Side(side), Source: source, Partition: "p", Generation: gen, Position: pos}
}

func TestHTTPGraceLatePeerRevokesUnmatchedInSameBatch(t *testing.T) {
	srv, clk := graceHTTPServer(t, 1000)

	if status, body := httpPost(t, srv, "/v1/records", httpGraceCommand("l1", "left", "l", 1, 100)); status != http.StatusAccepted {
		t.Fatalf("left ingest status=%d body=%s", status, body)
	}
	if status, body := httpPost(t, srv, "/v1/frontiers", httpFrontier("register", "right", "r", 1, 109)); status != http.StatusAccepted {
		t.Fatalf("register status=%d body=%s", status, body)
	}
	clk.now = 200
	status, body := httpPost(t, srv, "/v1/frontiers", httpFrontier("advance", "right", "r", 1, 111))
	if status != http.StatusAccepted {
		t.Fatalf("advance status=%d body=%s", status, body)
	}
	var sealBatch struct {
		ID     uint64          `json:"id"`
		Events []domain.Output `json:"events"`
	}
	if err := json.Unmarshal(body, &sealBatch); err != nil {
		t.Fatal(err)
	}
	if len(sealBatch.Events) != 1 || sealBatch.Events[0].Kind != domain.UnmatchedOutput {
		t.Fatalf("seal batch=%+v", sealBatch)
	}
	u := sealBatch.Events[0]
	if u.GraceDeadline != 1200 {
		t.Fatalf("grace deadline over HTTP = %d want 1200", u.GraceDeadline)
	}

	clk.now = 500
	status, body = httpPost(t, srv, "/v1/records", httpGraceCommand("r1", "right", "r", 1, 108))
	if status != http.StatusAccepted {
		t.Fatalf("late ingest status=%d body=%s", status, body)
	}
	var lateBatch struct {
		ID     uint64          `json:"id"`
		Events []domain.Output `json:"events"`
	}
	if err := json.Unmarshal(body, &lateBatch); err != nil {
		t.Fatal(err)
	}
	if lateBatch.ID != 2 || len(lateBatch.Events) != 2 {
		t.Fatalf("late batch must contain retraction+match in one batch: %+v", lateBatch)
	}
	if lateBatch.Events[0].Kind != domain.RetractOutput || lateBatch.Events[0].Retracts != u.ID {
		t.Fatalf("first event must retract %s: %+v", u.ID, lateBatch.Events[0])
	}
	if lateBatch.Events[1].Kind != domain.MatchOutput {
		t.Fatalf("second event must be match: %+v", lateBatch.Events[1])
	}

	var rejections []domain.Rejection
	if status := httpGetJSON(t, srv, "/v1/rejections", &rejections); status != http.StatusOK || len(rejections) != 0 {
		t.Fatalf("rejections status=%d items=%+v", status, rejections)
	}

	var outputs []domain.Output
	if status := httpGetJSON(t, srv, "/v1/outputs", &outputs); status != http.StatusOK {
		t.Fatalf("outputs status=%d", status)
	}
	kinds := map[domain.OutputKind]int{}
	for _, out := range outputs {
		kinds[out.Kind]++
		if out.ID == u.ID && out.Kind == domain.UnmatchedOutput {
			t.Fatal("revoked unmatched still served by /v1/outputs")
		}
	}
	if kinds[domain.MatchOutput] != 1 || kinds[domain.RetractOutput] != 1 || kinds[domain.UnmatchedOutput] != 0 {
		t.Fatalf("output kind counts over HTTP: %+v", kinds)
	}

	// Evidence graph links the retraction back to the sealed output.
	var edges []domain.EvidenceEdge
	if status := httpGetJSON(t, srv, "/v1/evidence?node="+u.ID, &edges); status != http.StatusOK {
		t.Fatalf("evidence status=%d", status)
	}
	foundRetract := false
	for _, edge := range edges {
		if edge.Kind == "retracts" && edge.To == u.ID {
			foundRetract = true
		}
	}
	if !foundRetract {
		t.Fatalf("no retracts evidence edge to sealed output %s: %+v", u.ID, edges)
	}
}

func TestHTTPGraceExpiredExposesQueryableRejectionReason(t *testing.T) {
	srv, clk := graceHTTPServer(t, 500)

	if status, body := httpPost(t, srv, "/v1/records", httpGraceCommand("l1", "left", "l", 1, 100)); status != http.StatusAccepted {
		t.Fatalf("left status=%d body=%s", status, body)
	}
	if status, body := httpPost(t, srv, "/v1/frontiers", httpFrontier("register", "right", "r", 1, 109)); status != http.StatusAccepted {
		t.Fatalf("register status=%d body=%s", status, body)
	}
	clk.now = 200
	status, body := httpPost(t, srv, "/v1/frontiers", httpFrontier("advance", "right", "r", 1, 111))
	if status != http.StatusAccepted {
		t.Fatalf("advance status=%d body=%s", status, body)
	}
	var sealBatch struct {
		Events []domain.Output `json:"events"`
	}
	if err := json.Unmarshal(body, &sealBatch); err != nil {
		t.Fatal(err)
	}
	u := sealBatch.Events[0]

	clk.now = 800 // past deadline 700
	status, body = httpPost(t, srv, "/v1/records", httpGraceCommand("r1", "right", "r", 1, 108))
	if status != http.StatusAccepted {
		t.Fatalf("expired late ingest status=%d body=%s", status, body)
	}
	var lateBatch struct {
		ID     uint64          `json:"id"`
		Events []domain.Output `json:"events"`
	}
	if err := json.Unmarshal(body, &lateBatch); err != nil {
		t.Fatal(err)
	}
	if lateBatch.ID != 0 || len(lateBatch.Events) != 0 {
		t.Fatalf("expired arrival must return an empty batch: %+v", lateBatch)
	}

	var rejections []domain.Rejection
	if status := httpGetJSON(t, srv, "/v1/rejections", &rejections); status != http.StatusOK || len(rejections) != 1 {
		t.Fatalf("rejections status=%d items=%+v", status, rejections)
	}
	r := rejections[0]
	if r.Reason != domain.ReasonGraceExpired || r.SealedOutput != u.ID || r.Deadline != 700 || r.At != 800 {
		t.Fatalf("rejection content wrong: %+v", r)
	}
	if r.LateRef.ID.Sequence != 1 || r.LateRef.ID.Source != "r" {
		t.Fatalf("late ref wrong: %+v", r.LateRef)
	}

	// Filters and the alias route.
	var byReason []domain.Rejection
	if httpGetJSON(t, srv, "/v1/rejections?reason=grace-period-expired", &byReason) != http.StatusOK || len(byReason) != 1 {
		t.Fatalf("reason filter failed: %+v", byReason)
	}
	var byNode []domain.Rejection
	if httpGetJSON(t, srv, "/v1/rejections?node="+u.ID, &byNode) != http.StatusOK || len(byNode) != 1 {
		t.Fatalf("node filter by sealed output failed: %+v", byNode)
	}
	var none []domain.Rejection
	if httpGetJSON(t, srv, "/v1/rejections?node=does-not-exist", &none) != http.StatusOK || len(none) != 0 {
		t.Fatalf("node filter should be empty: %+v", none)
	}
	var alias []domain.Rejection
	if httpGetJSON(t, srv, "/v1/late-rejections", &alias) != http.StatusOK || len(alias) != 1 {
		t.Fatalf("alias route failed: %+v", alias)
	}

	// The sealed conclusion is still served as an active unmatched.
	var outputs []domain.Output
	if httpGetJSON(t, srv, "/v1/outputs", &outputs) != http.StatusOK {
		t.Fatal("outputs status not ok")
	}
	sealedStillActive := false
	for _, out := range outputs {
		if out.ID == u.ID && out.Kind == domain.UnmatchedOutput {
			sealedStillActive = true
		}
		if out.Kind == domain.MatchOutput || out.Kind == domain.RetractOutput {
			t.Fatalf("expired scenario must not publish match/retract: %+v", out)
		}
	}
	if !sealedStillActive {
		t.Fatal("sealed unmatched disappeared from /v1/outputs")
	}
}
