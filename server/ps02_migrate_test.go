package server

import (
	"bytes"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"testing"
	"time"

	"peggedstream/domain"
	"peggedstream/runtime"
)

func ps02ServerRuntime(t *testing.T) (*runtime.Runtime, *httptest.Server) {
	t.Helper()
	dir := filepath.Join(t.TempDir(), "data")
	cfg := runtime.Config{
		DataDir:  dir,
		Contract: "bounded-v1",
		Window:   domain.Window{Before: 30, After: 30, LowerInclusive: true, UpperInclusive: true},
	}
	rt, err := runtime.Open(cfg, func() time.Time { return time.Unix(0, 100) })
	if err != nil {
		t.Fatal(err)
	}
	srv := httptest.NewServer(New(rt).Handler())
	t.Cleanup(srv.Close)
	return rt, srv
}

func TestPS02HTTPMigrateEndpoint(t *testing.T) {
	_, srv := ps02ServerRuntime(t)
	raw, err := os.ReadFile(filepath.Join("..", "testdata", "v1", "representative.json"))
	if err != nil {
		t.Fatal(err)
	}

	post := func(body []byte) (int, map[string]any) {
		resp, err := http.Post(srv.URL+"/v1/migrate", "application/json", bytes.NewReader(body))
		if err != nil {
			t.Fatal(err)
		}
		defer resp.Body.Close()
		var decoded map[string]any
		_ = json.NewDecoder(resp.Body).Decode(&decoded)
		return resp.StatusCode, decoded
	}

	status, report := post(raw)
	if status != http.StatusOK {
		t.Fatalf("migrate status=%d report=%+v", status, report)
	}
	if report["records_migrated"].(float64) != 2 || report["frontiers_migrated"].(float64) != 2 {
		t.Fatalf("report=%+v", report)
	}
	cursors := report["cursors_migrated"].(map[string]any)
	if cursors["settlement"].(float64) != 1 {
		t.Fatalf("cursors=%+v", cursors)
	}

	// The same running service now serves the reopened materials.
	resp, err := http.Get(srv.URL + "/v1/outputs")
	if err != nil {
		t.Fatal(err)
	}
	defer resp.Body.Close()
	var outputs []map[string]any
	if err := json.NewDecoder(resp.Body).Decode(&outputs); err != nil {
		t.Fatal(err)
	}
	if len(outputs) != 1 || outputs[0]["kind"] != "match" {
		t.Fatalf("outputs=%+v", outputs)
	}
	matchID := outputs[0]["id"].(string)

	// Evidence explains the pre-migration output's input sources over HTTP.
	resp, err = http.Get(srv.URL + "/v1/evidence?node=" + matchID)
	if err != nil {
		t.Fatal(err)
	}
	defer resp.Body.Close()
	var edges []map[string]any
	if err := json.NewDecoder(resp.Body).Decode(&edges); err != nil {
		t.Fatal(err)
	}
	if len(edges) != 2 {
		t.Fatalf("evidence edges=%+v", edges)
	}

	// Re-posting the same snapshot is an idempotent resume.
	status, again := post(raw)
	if status != http.StatusOK || again["resumed"] != true {
		t.Fatalf("idempotent re-post status=%d body=%+v", status, again)
	}

	// Corrupt and semantically incomplete snapshots are explicitly rejected.
	for _, bad := range [][]byte{
		[]byte(`{broken`),
		[]byte(`{"format":"nope","records":[],"frontiers":{},"cursors":{}}`),
		[]byte(`{"format":"peggedstream-v1","records":[{"side":"left","source":"s","partition":"p","sequence":1,"timestamp":1}],"frontiers":{},"cursors":{}}`),
	} {
		status, body := post(bad)
		if status != http.StatusBadRequest {
			t.Fatalf("bad snapshot status=%d body=%+v", status, body)
		}
	}

	// Migration status endpoint reports the in-process report.
	resp, err = http.Get(srv.URL + "/v1/migration")
	if err != nil {
		t.Fatal(err)
	}
	defer resp.Body.Close()
	var statusBody map[string]any
	if err := json.NewDecoder(resp.Body).Decode(&statusBody); err != nil {
		t.Fatal(err)
	}
	if statusBody["report"] == nil {
		t.Fatalf("migration status missing report: %+v", statusBody)
	}
}

func TestPS02HTTPMigrateConflictOnDifferentSnapshot(t *testing.T) {
	_, srv := ps02ServerRuntime(t)
	raw, err := os.ReadFile(filepath.Join("..", "testdata", "v1", "representative.json"))
	if err != nil {
		t.Fatal(err)
	}
	post := func(body []byte) int {
		resp, err := http.Post(srv.URL+"/v1/migrate", "application/json", bytes.NewReader(body))
		if err != nil {
			t.Fatal(err)
		}
		defer resp.Body.Close()
		return resp.StatusCode
	}
	if code := post(raw); code != http.StatusOK {
		t.Fatalf("first migrate code=%d", code)
	}
	other := []byte(`{"format":"peggedstream-v1","records":[{"side":"left","source":"other","partition":"p0","sequence":1,"key":"k","timestamp":1}],"frontiers":{},"cursors":{}}`)
	if code := post(other); code != http.StatusConflict {
		t.Fatalf("different digest should conflict, got %d", code)
	}
}
