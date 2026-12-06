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

func TestHTTPJoinConsumerAndEvidenceFlow(t *testing.T) {
	rt, err := runtime.Open(runtime.Config{DataDir: filepath.Join(t.TempDir(), "data"), Contract: "http-test", Window: domain.Window{Before: 10, After: 10, LowerInclusive: true, UpperInclusive: true}}, func() time.Time { return time.Unix(0, 100) })
	if err != nil {
		t.Fatal(err)
	}
	server := httptest.NewServer(New(rt).Handler())
	defer server.Close()
	post := func(path string, value any) (int, map[string]any) {
		raw, _ := json.Marshal(value)
		response, err := http.Post(server.URL+path, "application/json", bytes.NewReader(raw))
		if err != nil {
			t.Fatal(err)
		}
		defer response.Body.Close()
		var body map[string]any
		_ = json.NewDecoder(response.Body).Decode(&body)
		return response.StatusCode, body
	}
	right := domain.Command{RequestID: "r1", Kind: domain.Upsert, ID: domain.RecordID{Side: domain.Right, Source: "r", Partition: "p", Sequence: 1}, Key: "k", EventTime: 105, Version: 1}
	left := domain.Command{RequestID: "l1", Kind: domain.Upsert, ID: domain.RecordID{Side: domain.Left, Source: "l", Partition: "p", Sequence: 1}, Key: "k", EventTime: 100, Version: 1}
	if status, _ := post("/v1/records", right); status != http.StatusAccepted {
		t.Fatalf("right status %d", status)
	}
	if status, body := post("/v1/records", left); status != http.StatusAccepted || body["id"].(float64) != 1 {
		t.Fatalf("left status=%d body=%+v", status, body)
	}
	if status, body := post("/v1/consumers/open", map[string]string{"name": "sink"}); status != http.StatusCreated || body["generation"].(float64) != 1 {
		t.Fatalf("consumer status=%d body=%+v", status, body)
	}
	response, err := http.Get(server.URL + "/v1/consumers/sink/poll?generation=1&after=0&limit=10")
	if err != nil {
		t.Fatal(err)
	}
	defer response.Body.Close()
	var batches []map[string]any
	if err = json.NewDecoder(response.Body).Decode(&batches); err != nil {
		t.Fatal(err)
	}
	if len(batches) != 1 {
		t.Fatalf("batches %+v", batches)
	}
}

func TestHTTPAdminWindowFlow(t *testing.T) {
	rt, err := runtime.Open(runtime.Config{DataDir: filepath.Join(t.TempDir(), "data"), Contract: "http-test", Window: domain.Window{Before: 10, After: 10, LowerInclusive: true, UpperInclusive: true}}, func() time.Time { return time.Unix(0, 100) })
	if err != nil {
		t.Fatal(err)
	}
	server := httptest.NewServer(New(rt).Handler())
	defer server.Close()
	post := func(path string, value any) (int, map[string]any) {
		raw, _ := json.Marshal(value)
		response, err := http.Post(server.URL+path, "application/json", bytes.NewReader(raw))
		if err != nil {
			t.Fatal(err)
		}
		defer response.Body.Close()
		var body map[string]any
		_ = json.NewDecoder(response.Body).Decode(&body)
		return response.StatusCode, body
	}
	newWindow := map[string]any{"before": 5, "after": 5, "lower_inclusive": true, "upper_inclusive": true}
	if status, _ := post("/v1/admin/window", newWindow); status != http.StatusConflict {
		t.Fatalf("window change without pause status %d", status)
	}
	if status, body := post("/v1/admin/pause", map[string]string{}); status != http.StatusAccepted || body["paused"] != true {
		t.Fatalf("pause status=%d body=%+v", status, body)
	}
	record := map[string]any{"request_id": "l1", "kind": "upsert", "id": map[string]any{"side": "left", "source": "l", "partition": "p", "sequence": 1}, "key": "k", "event_time": 100, "version": 1}
	if status, _ := post("/v1/records", record); status != http.StatusConflict {
		t.Fatalf("ingest while paused status %d", status)
	}
	status, body := post("/v1/admin/window", newWindow)
	if status != http.StatusAccepted || body["effective_offset"].(float64) == 0 {
		t.Fatalf("window change status=%d body=%+v", status, body)
	}
	response, err := http.Get(server.URL + "/v1/admin/status")
	if err != nil {
		t.Fatal(err)
	}
	defer response.Body.Close()
	var statusBody map[string]any
	if err = json.NewDecoder(response.Body).Decode(&statusBody); err != nil {
		t.Fatal(err)
	}
	window := statusBody["window"].(map[string]any)
	if statusBody["paused"] != true || window["before"].(float64) != 5 || window["after"].(float64) != 5 {
		t.Fatalf("status %+v", statusBody)
	}
	if status, body := post("/v1/admin/resume", map[string]string{}); status != http.StatusAccepted || body["paused"] != false {
		t.Fatalf("resume status=%d body=%+v", status, body)
	}
	if status, _ := post("/v1/records", record); status != http.StatusAccepted {
		t.Fatalf("ingest after resume status %d", status)
	}
}
