package replay

import (
	"encoding/json"
	"errors"
	"os"
	"path/filepath"
)

// PartitionProof states how far the checkpoint state covers one input
// partition: the sequence high-water mark and the absolute WAL offset of the
// frame that carried it. A zero high-water mark means the partition has no
// sealed input yet.
type PartitionProof struct {
	Side          string `json:"side"`
	Source        string `json:"source"`
	Partition     string `json:"partition"`
	LastSequence  uint64 `json:"last_sequence"`
	LastWALOffset uint64 `json:"last_wal_offset"`
}

// FrontierProof pins one registered frontier partition as captured in the
// checkpoint, including its generation, position and idle/retire state.
type FrontierProof struct {
	Key        string `json:"key"`
	Side       string `json:"side"`
	Source     string `json:"source"`
	Partition  string `json:"partition"`
	Generation uint64 `json:"generation"`
	Position   int64  `json:"position"`
	IdleEpoch  uint64 `json:"idle_epoch"`
	IdleUntil  int64  `json:"idle_until"`
	Retired    bool   `json:"retired"`
}

// OutputProof records how far durable output reaches and enumerates every
// output identity the join state references, so truncation can prove that
// deleting input frames cannot orphan or replay a published output.
type OutputProof struct {
	LastBatchID uint64   `json:"last_batch_id"`
	OutputIDs   []string `json:"output_ids"`
}

// ConsumerProof is the durable generation-fenced read position of one
// consumer; without it a restart could redeliver already acknowledged batches.
type ConsumerProof struct {
	Name       string `json:"name"`
	Generation uint64 `json:"generation"`
	AckBatch   uint64 `json:"ack_batch"`
}

// Boundaries enumerates exactly what a checkpoint covers. Truncation is
// permitted only up to the point where every boundary is consistent with the
// live state and the durable outbox.
type Boundaries struct {
	// InputWALOffset is the absolute WAL offset of the last input frame the
	// checkpoint state incorporates.
	InputWALOffset uint64 `json:"input_wal_offset"`
	// Inputs proves, per partition, the sealed sequence and its frame offset.
	Inputs []PartitionProof `json:"inputs"`
	// Frontiers proves every frontier partition captured by the checkpoint.
	Frontiers []FrontierProof `json:"frontiers"`
	// Outputs proves durable outbox coverage of every referenced output.
	Outputs OutputProof `json:"outputs"`
	// Consumers proves every generation-fenced consumer read position.
	Consumers []ConsumerProof `json:"consumers"`
}

type Checkpoint struct {
	Format    int             `json:"format"`
	WALOffset uint64          `json:"wal_offset"`
	CreatedAt int64           `json:"created_at"`
	State     json.RawMessage `json:"state"`
	// Boundaries is populated by format 2 checkpoints. Format 1 checkpoints
	// leave it nil and are recovered without truncation.
	Boundaries *Boundaries `json:"boundaries,omitempty"`
}

const (
	FormatLegacy = 1
	FormatV2     = 2
)

func WriteCheckpoint(path string, checkpoint Checkpoint) error {
	if checkpoint.Format != FormatV2 {
		return errors.New("checkpoint format must be 2")
	}
	if checkpoint.Boundaries == nil {
		return errors.New("checkpoint boundaries are required")
	}
	if checkpoint.WALOffset != checkpoint.Boundaries.InputWALOffset {
		return errors.New("checkpoint wal_offset must match input boundary")
	}
	raw, err := json.MarshalIndent(checkpoint, "", "  ")
	if err != nil {
		return err
	}
	if err := os.MkdirAll(filepath.Dir(path), 0o755); err != nil {
		return err
	}
	temp, err := os.CreateTemp(filepath.Dir(path), ".checkpoint-*.tmp")
	if err != nil {
		return err
	}
	tempPath := temp.Name()
	defer os.Remove(tempPath)
	if err = temp.Chmod(0o600); err == nil {
		_, err = temp.Write(raw)
	}
	if err == nil {
		err = temp.Sync()
	}
	closeErr := temp.Close()
	if err == nil {
		err = closeErr
	}
	if err != nil {
		return err
	}
	if err = os.Rename(tempPath, path); err != nil {
		return err
	}
	return syncDir(filepath.Dir(path))
}

func ReadCheckpoint(path string) (Checkpoint, error) {
	raw, err := os.ReadFile(path)
	if err != nil {
		return Checkpoint{}, err
	}
	var checkpoint Checkpoint
	if err := json.Unmarshal(raw, &checkpoint); err != nil {
		return Checkpoint{}, err
	}
	switch checkpoint.Format {
	case FormatLegacy:
		// Legacy checkpoints carry only a bare offset; they remain recoverable
		// but never authorize truncation because they have no boundaries.
		return checkpoint, nil
	case FormatV2:
		if checkpoint.Boundaries == nil {
			return Checkpoint{}, errors.New("v2 checkpoint is missing boundaries")
		}
		if checkpoint.WALOffset != checkpoint.Boundaries.InputWALOffset {
			return Checkpoint{}, errors.New("v2 checkpoint wal_offset disagrees with input boundary")
		}
		return checkpoint, nil
	default:
		return Checkpoint{}, errors.New("unsupported checkpoint format")
	}
}
