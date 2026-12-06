package replay

import (
	"encoding/json"
	"errors"
	"sort"
)

type V1Record struct {
	Side      string            `json:"side"`
	Source    string            `json:"source"`
	Partition string            `json:"partition"`
	Sequence  uint64            `json:"sequence"`
	Key       string            `json:"key"`
	Timestamp int64             `json:"timestamp"`
	Payload   map[string]string `json:"payload,omitempty"`
	Deleted   bool              `json:"deleted,omitempty"`
}

type V1Snapshot struct {
	Format    string            `json:"format"`
	Records   []V1Record        `json:"records"`
	Frontiers map[string]int64  `json:"frontiers"`
	Cursors   map[string]uint64 `json:"cursors"`
}

func EncodeV1(snapshot V1Snapshot) ([]byte, error) {
	if snapshot.Format == "" {
		snapshot.Format = V1Format
	}
	if snapshot.Format != V1Format {
		return nil, errors.New("invalid v1 format")
	}
	sort.Slice(snapshot.Records, func(i, j int) bool {
		a, b := snapshot.Records[i], snapshot.Records[j]
		if a.Side != b.Side {
			return a.Side < b.Side
		}
		if a.Source != b.Source {
			return a.Source < b.Source
		}
		if a.Partition != b.Partition {
			return a.Partition < b.Partition
		}
		return a.Sequence < b.Sequence
	})
	return json.MarshalIndent(snapshot, "", "  ")
}

func DecodeV1(raw []byte) (V1Snapshot, error) {
	var snapshot V1Snapshot
	if err := json.Unmarshal(raw, &snapshot); err != nil {
		return snapshot, err
	}
	if snapshot.Format != V1Format {
		return snapshot, errors.New("not a peggedstream v1 snapshot")
	}
	// Structural decoding alone is not enough for migration: refuse snapshots
	// whose records, frontier keys or cursors are semantically incomplete.
	if err := ValidateV1(snapshot); err != nil {
		return snapshot, err
	}
	return snapshot, nil
}
