package temporal

import (
	"encoding/json"
	"strings"
	"testing"

	"peggedstream/domain"
)

// TestSnapshotFormatStaysBackwardCompatible pins the on-disk JSON shape. The
// ordered probe index is rebuilt in memory and must never be persisted: an
// existing checkpoint written by the pre-optimization build must restore and
// serve identical candidates.
func TestSnapshotFormatStaysBackwardCompatible(t *testing.T) {
	idx := NewIndex()
	records := []domain.Record{
		{ID: domain.RecordID{Side: domain.Right, Source: "r", Partition: "p", Sequence: 1}, Key: "hot", EventTime: 100, Version: 1, Payload: map[string]string{"a": "1"}},
		{ID: domain.RecordID{Side: domain.Right, Source: "r", Partition: "p", Sequence: 2}, Key: "hot", EventTime: 120, Version: 1},
		{ID: domain.RecordID{Side: domain.Right, Source: "r", Partition: "p", Sequence: 1}, Key: "hot", EventTime: 100, Version: 2, Deleted: true},
	}
	for _, r := range records {
		if _, err := idx.Put(r); err != nil {
			t.Fatal(err)
		}
	}
	raw, err := json.Marshal(idx.Snapshot())
	if err != nil {
		t.Fatal(err)
	}
	text := string(raw)
	// The serialized form contains only the historical versions and the
	// active-index pointer; no ordered/treap field may leak onto disk.
	for _, leaked := range []string{"ordered", "treap", "keyTree", "prio"} {
		if strings.Contains(text, leaked) {
			t.Fatalf("internal probe structure leaked into snapshot: %s", text)
		}
	}
	if !strings.Contains(text, `"histories"`) || !strings.Contains(text, `"versions"`) || !strings.Contains(text, `"active"`) {
		t.Fatalf("snapshot missing legacy fields: %s", text)
	}

	// A hand-authored legacy snapshot (exactly the old on-disk shape) must
	// restore and produce correct range candidates via the rebuilt index.
	legacy := `{"histories":{
"right/r/p/00000000000000000001":{"versions":[
  {"id":{"side":"right","source":"r","partition":"p","sequence":1},"key":"hot","event_time":100,"version":1},
  {"id":{"side":"right","source":"r","partition":"p","sequence":1},"key":"hot","event_time":100,"version":2,"deleted":true}
],"active":1},
"right/r/p/00000000000000000002":{"versions":[
  {"id":{"side":"right","source":"r","partition":"p","sequence":2},"key":"hot","event_time":120,"version":1}
],"active":0}}}`
	var snap IndexSnapshot
	if err := json.Unmarshal([]byte(legacy), &snap); err != nil {
		t.Fatal(err)
	}
	restored := Restore(snap)
	got := restored.Candidates(domain.Right, "hot", 90, 130, true, true)
	if len(got) != 1 || got[0].ID.Sequence != 2 || got[0].Version != 1 {
		t.Fatalf("legacy snapshot did not restore into a working ordered index: %+v", got)
	}
	// The deleted record stays hidden and its history remains queryable.
	if active, ok := restored.Active(domain.RecordID{Side: domain.Right, Source: "r", Partition: "p", Sequence: 1}); !ok || !active.Deleted || active.Version != 2 {
		t.Fatalf("unexpected active state after legacy restore: %+v %v", active, ok)
	}
	if _, ok := restored.Version(domain.RecordRef{ID: domain.RecordID{Side: domain.Right, Source: "r", Partition: "p", Sequence: 1}, Version: 1}); !ok {
		t.Fatal("historical version lost across legacy restore")
	}
}
