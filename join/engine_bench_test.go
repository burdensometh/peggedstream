package join

import (
	"fmt"
	"testing"

	"peggedstream/domain"
	"peggedstream/frontier"
	"peggedstream/temporal"
)

func buildHotEngine(b *testing.B, history int) (*Engine, *temporal.Index) {
	b.Helper()
	idx := temporal.NewIndex()
	f := frontier.NewTracker()
	e, err := New(domain.Window{Before: 50, After: 50, LowerInclusive: true, UpperInclusive: true}, "bench", idx, f)
	if err != nil {
		b.Fatal(err)
	}
	// A long right-side history all sharing one key, spread over a wide
	// event-time domain so each window selects only a few records.
	for i := 1; i <= history; i++ {
		r := domain.Record{ID: domain.RecordID{Side: domain.Right, Source: "r", Partition: "p0", Sequence: uint64(i)}, Key: "hot", EventTime: int64(i * 100), Version: 1, Payload: map[string]string{"v": "x"}}
		if _, err := e.Apply(r, 0); err != nil {
			b.Fatal(err)
		}
	}
	return e, idx
}

// BenchmarkApplyHotKey measures the full input path (index maintenance plus
// window candidate enumeration) against an ever-growing hot-key history. The
// per-input cost stays flat as the key's history grows because candidate
// enumeration now touches only the matched time slice.
func BenchmarkApplyHotKey(b *testing.B) {
	for _, history := range []int{1_000, 10_000, 50_000} {
		b.Run(fmt.Sprintf("indexed/history=%d", history), func(b *testing.B) {
			e, _ := buildHotEngine(b, history)
			b.ResetTimer()
			for i := 0; i < b.N; i++ {
				r := domain.Record{ID: domain.RecordID{Side: domain.Left, Source: "l", Partition: "p0", Sequence: uint64(history + i + 1)}, Key: "hot", EventTime: int64(history)*100/2 + int64(i%7), Version: 1, Payload: map[string]string{"v": "x"}}
				if _, err := e.Apply(r, 0); err != nil {
					b.Fatal(err)
				}
			}
		})
	}
}

// BenchmarkApplyHotKeyFullScan is the reference input path with the legacy
// enumeration: for every new left record it walks every active record and
// filters the hot-key window by hand. Its cost grows with the total history.
func BenchmarkApplyHotKeyFullScan(b *testing.B) {
	for _, history := range []int{1_000, 10_000, 50_000} {
		b.Run(fmt.Sprintf("fullscan/history=%d", history), func(b *testing.B) {
			e, idx := buildHotEngine(b, history)
			window := e.window
			b.ResetTimer()
			for i := 0; i < b.N; i++ {
				r := domain.Record{ID: domain.RecordID{Side: domain.Left, Source: "l", Partition: "p0", Sequence: uint64(history + i + 1)}, Key: "hot", EventTime: int64(history)*100/2 + int64(i%7), Version: 1}
				minTime, maxTime, minInc, maxInc := window.OppositeRange(r.EventTime, r.ID.Side)
				all := idx.AllActive()
				var hits int
				for _, candidate := range all {
					if candidate.ID.Side != domain.Right || candidate.Key != "hot" || candidate.Deleted {
						continue
					}
					lowOK := candidate.EventTime > minTime || (minInc && candidate.EventTime == minTime)
					highOK := candidate.EventTime < maxTime || (maxInc && candidate.EventTime == maxTime)
					if lowOK && highOK && window.Contains(r.EventTime, candidate.EventTime) {
						hits++
					}
				}
				_ = hits
			}
		})
	}
}
