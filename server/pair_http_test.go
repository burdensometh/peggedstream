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

func ps14HTTPEnv(t *testing.T) (*httptest.Server, *runtime.Runtime) {
	t.Helper()
	rt, err := runtime.Open(runtime.Config{
		DataDir:  filepath.Join(t.TempDir(), "data"),
		Contract: "ps14-http-contract",
		Window:   domain.Window{Before: 30, After: 30, LowerInclusive: true, UpperInclusive: true},
	}, func() time.Time { return time.Unix(0, 42) })
	if err != nil {
		t.Fatal(err)
	}
	srv := httptest.NewServer(server.New(rt).Handler())
	t.Cleanup(srv.Close)
	return srv, rt
}

func ps14PostJSON(t *testing.T, srv *httptest.Server, path string, body any) (int, map[string]any) {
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
	var decoded map[string]any
	_ = json.NewDecoder(resp.Body).Decode(&decoded)
	return resp.StatusCode, decoded
}

func ps14HTTPPair(request string, lSeq, rSeq uint64) map[string]any {
	return map[string]any{
		"request_id": request,
		"left": map[string]any{
			"request_id": "inner-" + request + "-l",
			"kind":       "upsert",
			"id":         map[string]any{"side": "left", "source": "orders", "partition": "p0", "sequence": lSeq},
			"key":        "acct-7", "event_time": 100, "version": 1,
			"payload": map[string]string{"order": request},
		},
		"right": map[string]any{
			"request_id": "inner-" + request + "-r",
			"kind":       "upsert",
			"id":         map[string]any{"side": "right", "source": "payments", "partition": "p0", "sequence": rSeq},
			"key":        "acct-7", "event_time": 108, "version": 1,
			"payload": map[string]string{"payment": request},
		},
	}
}

func TestPS14HTTPPairsEndpointFlow(t *testing.T) {
	srv, _ := ps14HTTPEnv(t)

	// Canonical endpoint commits one batch with one match event.
	status, body := ps14PostJSON(t, srv, "/v1/pairs", ps14HTTPPair("http-pair-1", 1, 1))
	if status != http.StatusAccepted {
		t.Fatalf("pair status=%d body=%+v", status, body)
	}
	if body["id"].(float64) != 1 {
		t.Fatalf("batch id=%v body=%+v", body["id"], body)
	}
	events, ok := body["events"].([]any)
	if !ok || len(events) != 1 {
		t.Fatalf("events=%+v", body["events"])
	}
	match := events[0].(map[string]any)
	if match["kind"] != "match" {
		t.Fatalf("event kind=%v", match["kind"])
	}

	// Exact retry is accepted (duplicate) without a new batch.
	status, body = ps14PostJSON(t, srv, "/v1/pairs", ps14HTTPPair("http-pair-1", 1, 1))
	if status != http.StatusAccepted {
		t.Fatalf("retry status=%d body=%+v", status, body)
	}

	// Same request id with changed content is rejected.
	changed := ps14HTTPPair("http-pair-1", 1, 1)
	changed["right"].(map[string]any)["payload"] = map[string]string{"payment": "tampered"}
	if status, body = ps14PostJSON(t, srv, "/v1/pairs", changed); status != http.StatusBadRequest {
		t.Fatalf("reuse status=%d body=%+v", status, body)
	}

	// Either-side sequence failure rejects the whole transaction.
	bad := ps14HTTPPair("http-pair-bad", 1, 8)
	if status, body = ps14PostJSON(t, srv, "/v1/pairs", bad); status != http.StatusBadRequest {
		t.Fatalf("bad pair status=%d body=%+v", status, body)
	}

	// The alias route works on independent partitions.
	aliasPair := map[string]any{
		"request_id": "alias-pair-1",
		"left": map[string]any{
			"kind": "upsert",
			"id":   map[string]any{"side": "left", "source": "orders2", "partition": "q", "sequence": 1},
			"key":  "k2", "event_time": 200, "version": 1,
		},
		"right": map[string]any{
			"kind": "upsert",
			"id":   map[string]any{"side": "right", "source": "payments2", "partition": "q", "sequence": 1},
			"key":  "k2", "event_time": 205, "version": 1,
		},
	}
	if status, body = ps14PostJSON(t, srv, "/v1/records/pair", aliasPair); status != http.StatusAccepted {
		t.Fatalf("alias route status=%d body=%+v", status, body)
	}
	if body["id"].(float64) != 2 {
		t.Fatalf("alias batch id=%v", body["id"])
	}

	// Alternate wire shape (left_command/right_command) is accepted.
	alt := map[string]any{
		"request_id":    "alt-pair-1",
		"left_command":  map[string]any{"kind": "upsert", "id": map[string]any{"side": "left", "source": "ol", "partition": "p", "sequence": 1}, "key": "ka", "event_time": 10, "version": 1},
		"right_command": map[string]any{"kind": "upsert", "id": map[string]any{"side": "right", "source": "or", "partition": "p", "sequence": 1}, "key": "ka", "event_time": 12, "version": 1},
	}
	if status, body = ps14PostJSON(t, srv, "/v1/pairs", alt); status != http.StatusAccepted {
		t.Fatalf("alt shape status=%d body=%+v", status, body)
	}

	// Ordinary single-record ingestion still works over the original route.
	single := map[string]any{
		"request_id": "http-single-1", "kind": "upsert",
		"id":  map[string]any{"side": "left", "source": "solo", "partition": "p", "sequence": 1},
		"key": "ks", "event_time": 1, "version": 1,
	}
	if status, body = ps14PostJSON(t, srv, "/v1/records", single); status != http.StatusAccepted {
		t.Fatalf("single record status=%d body=%+v", status, body)
	}

	// Outputs endpoint shows the three pair matches.
	resp, err := http.Get(srv.URL + "/v1/outputs")
	if err != nil {
		t.Fatal(err)
	}
	defer resp.Body.Close()
	var outputs []map[string]any
	if err := json.NewDecoder(resp.Body).Decode(&outputs); err != nil {
		t.Fatal(err)
	}
	matches := 0
	for _, out := range outputs {
		if out["kind"] == "match" {
			matches++
		}
	}
	if matches != 3 {
		t.Fatalf("outputs matches=%d outputs=%+v", matches, outputs)
	}
}

func TestPS14HTTPPairRejectsUnknownFieldsAndBadShape(t *testing.T) {
	srv, _ := ps14HTTPEnv(t)

	// Unknown fields keep the API's strict contract on the canonical shape.
	raw := []byte(`{"request_id":"strict-1","unexpected":true,
		"left":{"kind":"upsert","id":{"side":"left","source":"s","partition":"p","sequence":1},"key":"k","event_time":1,"version":1},
		"right":{"kind":"upsert","id":{"side":"right","source":"s","partition":"p","sequence":1},"key":"k","event_time":2,"version":1}}`)
	resp, err := http.Post(srv.URL+"/v1/pairs", "application/json", bytes.NewReader(raw))
	if err != nil {
		t.Fatal(err)
	}
	resp.Body.Close()
	if resp.StatusCode != http.StatusBadRequest {
		t.Fatalf("unknown field status=%d", resp.StatusCode)
	}

	// Pair with a side mismatch is rejected.
	badSide := ps14HTTPPair("side-bad", 1, 1)
	badSide["right"].(map[string]any)["id"].(map[string]any)["side"] = "left"
	if status, body := ps14PostJSON(t, srv, "/v1/pairs", badSide); status != http.StatusBadRequest {
		t.Fatalf("side mismatch status=%d body=%+v", status, body)
	}
}
