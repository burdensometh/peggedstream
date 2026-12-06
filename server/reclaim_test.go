package server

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
)

func newReclaimServer(t *testing.T) (*httptest.Server, *runtime.Runtime) {
	t.Helper()
	rt, err := runtime.Open(runtime.Config{
		DataDir:  filepath.Join(t.TempDir(), "data"),
		Contract: "reclaim-http",
		Window:   domain.Window{Before: 10, After: 10, LowerInclusive: true, UpperInclusive: true},
	}, func() time.Time { return time.Unix(0, 100) })
	if err != nil {
		t.Fatal(err)
	}
	srv := httptest.NewServer(New(rt).Handler())
	t.Cleanup(srv.Close)
	return srv, rt
}

func postJSON(t *testing.T, srv *httptest.Server, path string, body any) (int, map[string]any) {
	t.Helper()
	raw, _ := json.Marshal(body)
	resp, err := http.Post(srv.URL+path, "application/json", bytes.NewReader(raw))
	if err != nil {
		t.Fatal(err)
	}
	defer resp.Body.Close()
	var decoded map[string]any
	_ = json.NewDecoder(resp.Body).Decode(&decoded)
	return resp.StatusCode, decoded
}

func TestHTTPReclaimRespectsWatermarkAndExposesCompact(t *testing.T) {
	srv, _ := newReclaimServer(t)
	right := domain.Command{RequestID: "r1", Kind: domain.Upsert, ID: domain.RecordID{Side: domain.Right, Source: "r", Partition: "p", Sequence: 1}, Key: "k", EventTime: 105, Version: 1}
	left := domain.Command{RequestID: "l1", Kind: domain.Upsert, ID: domain.RecordID{Side: domain.Left, Source: "l", Partition: "p", Sequence: 1}, Key: "k", EventTime: 100, Version: 1}
	postJSON(t, srv, "/v1/records", right)
	_, matchResp := postJSON(t, srv, "/v1/records", left)
	matchID := matchResp["events"].([]any)[0].(map[string]any)["id"].(string)

	// Retire the match so its output is no longer active.
	del := domain.Command{RequestID: "del1", Kind: domain.Delete, ID: left.ID, Key: "k", EventTime: 100, Version: 2}
	postJSON(t, srv, "/v1/records", del)

	if status, body := postJSON(t, srv, "/v1/consumers/open", map[string]string{"name": "sink"}); status != http.StatusCreated {
		t.Fatalf("open consumer: %d %+v", status, body)
	}
	// Drain and ack both batches.
	pollResp, err := http.Get(srv.URL + "/v1/consumers/sink/poll?generation=1&after=0&limit=10")
	if err != nil {
		t.Fatal(err)
	}
	var batches []map[string]any
	_ = json.NewDecoder(pollResp.Body).Decode(&batches)
	pollResp.Body.Close()
	lastBatch := uint64(0)
	for _, b := range batches {
		lastBatch = uint64(b["id"].(float64))
	}
	if status, _ := postJSON(t, srv, "/v1/consumers/sink/ack", map[string]uint64{"generation": 1, "batch": lastBatch}); status != http.StatusNoContent {
		t.Fatalf("ack status %d", status)
	}

	// Before reclaim the output is live.
	if status, _ := postJSON(t, srv, "/v1/reclaim", nil); status != http.StatusOK {
		t.Fatalf("reclaim status %d", status)
	}
	// The match body is now compact evidence.
	resp, err := http.Get(srv.URL + "/v1/compact?output=" + matchID)
	if err != nil {
		t.Fatal(err)
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		t.Fatalf("compact lookup status %d", resp.StatusCode)
	}
	var unit map[string]any
	if err := json.NewDecoder(resp.Body).Decode(&unit); err != nil {
		t.Fatal(err)
	}
	if unit["output_id"] != matchID || unit["digest"] == nil || unit["digest"] == "" {
		t.Fatalf("compact unit missing identity/digest: %+v", unit)
	}
	if unit["left"] == nil || unit["right"] == nil {
		t.Fatalf("compact unit lost input refs: %+v", unit)
	}

	// Listing all compact units works too.
	listResp, err := http.Get(srv.URL + "/v1/compact")
	if err != nil {
		t.Fatal(err)
	}
	defer listResp.Body.Close()
	var units []map[string]any
	if err := json.NewDecoder(listResp.Body).Decode(&units); err != nil {
		t.Fatal(err)
	}
	if len(units) != 2 {
		t.Fatalf("want match + retract compact units, got %d", len(units))
	}

	// An unknown reclaimed output is a clean error, not a 500.
	missing, err := http.Get(srv.URL + "/v1/compact?output=does-not-exist")
	if err != nil {
		t.Fatal(err)
	}
	defer missing.Body.Close()
	if missing.StatusCode != http.StatusBadRequest {
		t.Fatalf("unknown output status %d", missing.StatusCode)
	}
}

func TestHTTPReclaimNoopBeforeAcks(t *testing.T) {
	srv, rt := newReclaimServer(t)
	right := domain.Command{RequestID: "r1", Kind: domain.Upsert, ID: domain.RecordID{Side: domain.Right, Source: "r", Partition: "p", Sequence: 1}, Key: "k", EventTime: 105, Version: 1}
	left := domain.Command{RequestID: "l1", Kind: domain.Upsert, ID: domain.RecordID{Side: domain.Left, Source: "l", Partition: "p", Sequence: 1}, Key: "k", EventTime: 100, Version: 1}
	postJSON(t, srv, "/v1/records", right)
	postJSON(t, srv, "/v1/records", left)

	status, body := postJSON(t, srv, "/v1/reclaim", nil)
	if status != http.StatusOK {
		t.Fatalf("reclaim status %d", status)
	}
	// No consumer exists, so nothing is reclaimed.
	if body["reclaimed_batches"].(float64) != 0 {
		t.Fatalf("reclaimed without consumers: %+v", body)
	}
	if len(rt.CompactUnits()) != 0 {
		t.Fatalf("compact units should be empty: %+v", rt.CompactUnits())
	}
}
