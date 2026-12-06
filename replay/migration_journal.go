package replay

import (
	"encoding/json"
	"errors"
	"os"
	"path/filepath"
)

// MigrationJournalName is the durable progress file for a v1→current migration.
// It lives in the service data directory alongside input.wal, outbox.wal and
// checkpoint.json.
const MigrationJournalName = "migration.json"

// MigrationJournalFormat identifies the journal schema.
const MigrationJournalFormat = "peggedstream-migration-journal/v1"

// MigrationStage is the durable migration phase reached by the runner.
type MigrationStage string

const (
	MigrationStageValidated  MigrationStage = "validated"
	MigrationStageRecords    MigrationStage = "records"
	MigrationStageFrontiers  MigrationStage = "frontiers"
	MigrationStageCursors    MigrationStage = "cursors"
	MigrationStageCheckpoint MigrationStage = "checkpoint"
	MigrationStageDone       MigrationStage = "done"
)

// MigrationJournal records enough progress to resume an interrupted migration
// without duplicating outputs or advancing past unconfirmed batches. The
// authoritative exactly-once state remains the checksum-framed WAL/outbox and
// the checkpoint; the journal binds the directory to one snapshot digest and
// records which durable boundaries were crossed.
type MigrationJournal struct {
	Format           string            `json:"format"`
	SnapshotDigest   string            `json:"snapshot_digest"`
	Source           string            `json:"source,omitempty"`
	Stage            MigrationStage    `json:"stage"`
	RecordsTotal     int               `json:"records_total"`
	RecordsDone      int               `json:"records_done"`
	FrontiersTotal   int               `json:"frontiers_total"`
	FrontiersDone    int               `json:"frontiers_done"`
	Cursors          map[string]uint64 `json:"cursors,omitempty"`
	ConfirmedBatches []uint64          `json:"confirmed_batches,omitempty"`
	CheckpointOffset uint64            `json:"checkpoint_offset,omitempty"`
	StartedAt        int64             `json:"started_at"`
	UpdatedAt        int64             `json:"updated_at"`
}

// WriteMigrationJournal atomically persists the journal (temp file + rename),
// mirroring checkpoint.json durability.
func WriteMigrationJournal(path string, journal *MigrationJournal) error {
	if journal == nil {
		return errors.New("migration journal is required")
	}
	if journal.Format == "" {
		journal.Format = MigrationJournalFormat
	}
	raw, err := json.MarshalIndent(journal, "", "  ")
	if err != nil {
		return err
	}
	if err := os.MkdirAll(filepath.Dir(path), 0o755); err != nil {
		return err
	}
	temp, err := os.CreateTemp(filepath.Dir(path), ".migration-*.tmp")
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

// ReadMigrationJournal loads a journal. A missing journal returns
// (nil, os.ErrNotExist) so callers can distinguish a fresh migration.
func ReadMigrationJournal(path string) (*MigrationJournal, error) {
	raw, err := os.ReadFile(path)
	if err != nil {
		return nil, err
	}
	var journal MigrationJournal
	if err := json.Unmarshal(raw, &journal); err != nil {
		return nil, err
	}
	if journal.Format != MigrationJournalFormat {
		return nil, errors.New("unsupported migration journal format")
	}
	if journal.SnapshotDigest == "" {
		return nil, errors.New("migration journal is missing snapshot digest")
	}
	return &journal, nil
}
