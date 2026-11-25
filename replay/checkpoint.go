package replay

import (
	"encoding/json"
	"errors"
	"os"
	"path/filepath"
)

type Checkpoint struct {
	Format    int             `json:"format"`
	WALOffset uint64          `json:"wal_offset"`
	CreatedAt int64           `json:"created_at"`
	State     json.RawMessage `json:"state"`
}

func WriteCheckpoint(path string, checkpoint Checkpoint) error {
	if checkpoint.Format < 1 {
		return errors.New("checkpoint format is required")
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
	return os.Rename(tempPath, path)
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
	if checkpoint.Format != 1 {
		return Checkpoint{}, errors.New("unsupported checkpoint format")
	}
	return checkpoint, nil
}
