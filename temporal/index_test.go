package temporal

import (
	"peggedstream/domain"
	"testing"
)

func rec(side domain.Side, sequence, version uint64, event int64, deleted bool) domain.Record {
	return domain.Record{ID: domain.RecordID{Side: side, Source: "s", Partition: "p", Sequence: sequence}, Key: "k", EventTime: event, Version: version, Deleted: deleted}
}

func TestCandidatesRespectBoundsAndActiveVersion(t *testing.T) {
	idx := NewIndex()
	if _, err := idx.Put(rec(domain.Right, 1, 1, 90, false)); err != nil {
		t.Fatal(err)
	}
	if _, err := idx.Put(rec(domain.Right, 2, 1, 110, false)); err != nil {
		t.Fatal(err)
	}
	got := idx.Candidates(domain.Right, "k", 90, 110, false, true)
	if len(got) != 1 || got[0].EventTime != 110 {
		t.Fatalf("unexpected candidates %+v", got)
	}
	if _, err := idx.Put(rec(domain.Right, 2, 2, 110, true)); err != nil {
		t.Fatal(err)
	}
	got = idx.Candidates(domain.Right, "k", 0, 200, true, true)
	if len(got) != 1 || got[0].ID.Sequence != 1 {
		t.Fatalf("delete remained visible: %+v", got)
	}
}

func TestSnapshotRestoresHistory(t *testing.T) {
	idx := NewIndex()
	_, _ = idx.Put(rec(domain.Left, 1, 1, 10, false))
	_, _ = idx.Put(rec(domain.Left, 1, 2, 10, true))
	copy := Restore(idx.Snapshot())
	if active, ok := copy.Active(rec(domain.Left, 1, 1, 0, false).ID); !ok || active.Version != 2 || !active.Deleted {
		t.Fatalf("unexpected active %+v %v", active, ok)
	}
	if _, ok := copy.Version(domain.RecordRef{ID: rec(domain.Left, 1, 1, 0, false).ID, Version: 1}); !ok {
		t.Fatal("historical version missing")
	}
}

func keyed(side domain.Side, sequence, version uint64, event int64, key string) domain.Record {
	r := rec(side, sequence, version, event, false)
	r.Key = key
	return r
}

func TestKeyMutationPreservesIdentityAndMovesActiveBucket(t *testing.T) {
	idx := NewIndex()
	original := keyed(domain.Left, 1, 1, 100, "old")
	if _, err := idx.Put(original); err != nil {
		t.Fatal(err)
	}
	amended := keyed(domain.Left, 1, 2, 100, "new")
	previous, err := idx.Put(amended)
	if err != nil {
		t.Fatalf("key amendment rejected: %v", err)
	}
	if previous == nil || previous.Key != "old" || previous.Version != 1 {
		t.Fatalf("previous version not reported: %+v", previous)
	}
	if active, ok := idx.Active(original.ID); !ok || active.Key != "new" || active.Version != 2 {
		t.Fatalf("active identity not preserved: %+v %v", active, ok)
	}
	if got := idx.Candidates(domain.Left, "old", 100, 100, true, true); len(got) != 0 {
		t.Fatalf("old key resurfaced: %+v", got)
	}
	if got := idx.Candidates(domain.Left, "new", 100, 100, true, true); len(got) != 1 || got[0].Version != 2 {
		t.Fatalf("new key missing: %+v", got)
	}
	if _, ok := idx.Version(domain.RecordRef{ID: original.ID, Version: 1}); !ok {
		t.Fatal("historical old-key version must remain for evidence")
	}

	restored := Restore(idx.Snapshot())
	if got := restored.Candidates(domain.Left, "old", 100, 100, true, true); len(got) != 0 {
		t.Fatalf("restored index resurrected old key: %+v", got)
	}
	if got := restored.Candidates(domain.Left, "new", 100, 100, true, true); len(got) != 1 {
		t.Fatalf("restored new key missing: %+v", got)
	}
}

func TestEventTimeRemainsImmutable(t *testing.T) {
	idx := NewIndex()
	_, _ = idx.Put(keyed(domain.Left, 1, 1, 100, "k"))
	if _, err := idx.Put(keyed(domain.Left, 1, 2, 101, "k")); err == nil {
		t.Fatal("event time mutation accepted")
	}
}
