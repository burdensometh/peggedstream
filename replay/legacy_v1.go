package replay

import (
	"encoding/json"
	"errors"
	"sort"

	"peggedstream/domain"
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
		snapshot.Format = "peggedstream-v1"
	}
	if snapshot.Format != "peggedstream-v1" {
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
	if snapshot.Format != "peggedstream-v1" {
		return snapshot, errors.New("not a peggedstream v1 snapshot")
	}
	for _, record := range snapshot.Records {
		side, err := domain.ParseSide(record.Side)
		if err != nil {
			return snapshot, err
		}
		id := domain.RecordID{Side: side, Source: record.Source, Partition: record.Partition, Sequence: record.Sequence}
		if err := id.Validate(); err != nil {
			return snapshot, err
		}
	}
	return snapshot, nil
}
