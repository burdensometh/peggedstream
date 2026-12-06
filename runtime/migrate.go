package runtime

import (
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"sort"
	"strings"
	"time"

	"peggedstream/domain"
	"peggedstream/publish"
	"peggedstream/replay"
)

// Migration errors.
var (
	// ErrMigrationDigestMismatch means the data directory's migration journal
	// is bound to a different v1 snapshot than the one being migrated.
	ErrMigrationDigestMismatch = errors.New("migration journal is bound to a different v1 snapshot")
	// ErrMigrationTargetBusy means the target directory already contains a
	// current-format store without a migration journal; migrating into it
	// would mix two stores.
	ErrMigrationTargetBusy = errors.New("data directory already contains a current-format store; migrate into an empty directory or retry the existing migration")
)

// MigrateOptions configures a v1 snapshot migration.
type MigrateOptions struct {
	// SnapshotPath is the v1 snapshot file on disk.
	SnapshotPath string
	// Raw is the v1 snapshot JSON bytes; used when SnapshotPath is empty.
	Raw []byte
	// Clock overrides the clock used for migration timestamps (tests).
	Clock Clock
	// Hooks observe durable migration boundaries. A hook returning an error
	// aborts at a clean boundary; retrying MigrateV1 resumes safely.
	Hooks *MigrationHooks
}

// MigrationHooks are deterministic interruption points for tests and operators.
type MigrationHooks struct {
	RecordStep   func(done, total int) error
	FrontierStep func(done, total int) error
}

// MigrationReport describes a completed (or resumed) migration.
type MigrationReport struct {
	SnapshotDigest string             `json:"snapshot_digest"`
	Source         string             `json:"source,omitempty"`
	DataDir        string             `json:"data_dir"`
	Resumed        bool               `json:"resumed"`
	Completed      bool               `json:"completed"`
	Records        int                `json:"records_migrated"`
	Frontiers      int                `json:"frontiers_migrated"`
	Cursors        map[string]uint64  `json:"cursors_migrated"`
	Batches        []publish.Batch    `json:"batches"`
	Outputs        []domain.Output    `json:"outputs"`
	Provenance     []OutputProvenance `json:"provenance"`
	JournalPath    string             `json:"journal_path"`
	CheckpointPath string             `json:"checkpoint_path"`
}

// OutputProvenance explains the pre-migration input source of one
// reconstructed output: the exact versioned record refs that produced it.
type OutputProvenance struct {
	OutputID string   `json:"output_id"`
	Kind     string   `json:"kind"`
	Cause    string   `json:"cause"`
	Left     string   `json:"left,omitempty"`
	Right    string   `json:"right,omitempty"`
	Inputs   []string `json:"inputs"`
}

// MigrateV1 validates a legacy peggedstream-v1 snapshot and materializes it
// into cfg.DataDir in the current on-disk format (checksum-framed input.wal
// and outbox.wal plus atomic checkpoint.json). The migration is staged and
// idempotent: interrupt it at any durable boundary and call MigrateV1 again
// with the same snapshot; retries never duplicate outputs and never advance
// consumer cursors past unconfirmed batches. After it returns, Open(cfg)
// reopens the migrated materials with their original record, frontier and
// cursor meanings.
func MigrateV1(cfg Config, opts MigrateOptions) (*MigrationReport, error) {
	if err := cfg.Validate(); err != nil {
		return nil, err
	}
	raw, source, err := loadV1SnapshotBytes(opts)
	if err != nil {
		return nil, err
	}
	plan, err := planV1Snapshot(raw)
	if err != nil {
		return nil, err
	}
	if opts.Clock == nil {
		opts.Clock = time.Now
	}
	if err := os.MkdirAll(cfg.DataDir, 0o755); err != nil {
		return nil, err
	}
	journalPath := filepath.Join(cfg.DataDir, replay.MigrationJournalName)
	journal, resumed, err := acquireMigrationJournal(journalPath, plan, source, opts.Clock)
	if err != nil {
		return nil, err
	}
	rt, err := Open(cfg, opts.Clock)
	if err != nil {
		// An interrupted append may have left a torn final frame in one of
		// the framed files. The migration journal proves these files belong
		// to this migration; repair only the incomplete tail and retry once.
		repaired, repairErr := repairMigrationTails(cfg.DataDir)
		if repairErr != nil {
			return nil, fmt.Errorf("migration store is corrupt and cannot be resumed: %w", repairErr)
		}
		if repaired > 0 {
			rt, err = Open(cfg, opts.Clock)
		}
		if err != nil {
			return nil, fmt.Errorf("open migration store: %w", err)
		}
	}
	return rt.runV1Migration(plan, journal, journalPath, source, resumed, opts.Hooks)
}

// Migrate is a short alias for MigrateV1.
func Migrate(cfg Config, opts MigrateOptions) (*MigrationReport, error) {
	return MigrateV1(cfg, opts)
}

// MigrateV1File is the file-oriented convenience entry point: migrate the v1
// snapshot at snapshotPath into cfg.DataDir with the given runtime config.
func MigrateV1File(cfg Config, snapshotPath string) (*MigrationReport, error) {
	return MigrateV1(cfg, MigrateOptions{SnapshotPath: snapshotPath})
}

// MigrateV1Bytes is the byte-oriented convenience entry point.
func MigrateV1Bytes(cfg Config, raw []byte) (*MigrationReport, error) {
	return MigrateV1(cfg, MigrateOptions{Raw: raw})
}

// MigrateV1Snapshot migrates an in-memory legacy snapshot (encoded with the
// v1 codec) into cfg.DataDir.
func MigrateV1Snapshot(cfg Config, snapshot replay.V1Snapshot) (*MigrationReport, error) {
	raw, err := replay.EncodeV1(snapshot)
	if err != nil {
		return nil, err
	}
	return MigrateV1(cfg, MigrateOptions{Raw: raw})
}

// MigrateV1 applies a legacy snapshot to an already-open runtime (used by the
// HTTP migration endpoint). It is the same staged, resumable driver as the
// file/CLI entry point.
func (r *Runtime) MigrateV1(raw []byte) (*MigrationReport, error) {
	plan, err := planV1Snapshot(raw)
	if err != nil {
		return nil, err
	}
	journalPath := filepath.Join(r.config.DataDir, replay.MigrationJournalName)
	journal, resumed, err := acquireMigrationJournal(journalPath, plan, "http", r.clock)
	if err != nil {
		return nil, err
	}
	return r.runV1Migration(plan, journal, journalPath, "http", resumed, nil)
}

// Migrate is the method alias for Runtime.MigrateV1.
func (r *Runtime) Migrate(raw []byte) (*MigrationReport, error) {
	return r.MigrateV1(raw)
}

// MigrationStatus returns the report of the most recent in-process migration
// (nil when this runtime has not migrated anything itself).
func (r *Runtime) MigrationStatus() *MigrationReport { return r.lastMigration.Load() }

func planV1Snapshot(raw []byte) (replay.V1MigrationPlan, error) {
	snapshot, err := replay.DecodeV1Strict(raw)
	if err != nil {
		return replay.V1MigrationPlan{}, err
	}
	plan, err := replay.PlanV1Migration(snapshot)
	if err != nil {
		return replay.V1MigrationPlan{}, err
	}
	return plan, nil
}

func loadV1SnapshotBytes(opts MigrateOptions) ([]byte, string, error) {
	if len(opts.Raw) > 0 {
		return append([]byte(nil), opts.Raw...), "request", nil
	}
	if strings.TrimSpace(opts.SnapshotPath) == "" {
		return nil, "", errors.New("migration requires SnapshotPath or Raw")
	}
	raw, err := os.ReadFile(opts.SnapshotPath)
	if err != nil {
		return nil, "", fmt.Errorf("read v1 snapshot %s: %w", opts.SnapshotPath, err)
	}
	return raw, opts.SnapshotPath, nil
}

func acquireMigrationJournal(path string, plan replay.V1MigrationPlan, source string, clock Clock) (*replay.MigrationJournal, bool, error) {
	existing, err := replay.ReadMigrationJournal(path)
	if err == nil {
		if existing.SnapshotDigest != plan.Digest {
			return nil, false, fmt.Errorf("%w: journal digest %s does not match snapshot digest %s",
				ErrMigrationDigestMismatch, existing.SnapshotDigest[:min(12, len(existing.SnapshotDigest))], plan.Digest[:min(12, len(plan.Digest))])
		}
		return existing, true, nil
	}
	if !errors.Is(err, os.ErrNotExist) {
		return nil, false, err
	}
	if busy, err := dataDirHasCurrentState(filepath.Dir(path)); err != nil {
		return nil, false, err
	} else if busy {
		return nil, false, ErrMigrationTargetBusy
	}
	now := clock().UnixNano()
	journal := &replay.MigrationJournal{
		Format:         replay.MigrationJournalFormat,
		SnapshotDigest: plan.Digest,
		Source:         source,
		Stage:          replay.MigrationStageValidated,
		RecordsTotal:   len(plan.Records),
		FrontiersTotal: len(plan.Frontiers),
		Cursors:        map[string]uint64{},
		StartedAt:      now,
		UpdatedAt:      now,
	}
	for _, cursor := range plan.Cursors {
		journal.Cursors[cursor.Name] = cursor.Position
	}
	if err := replay.WriteMigrationJournal(path, journal); err != nil {
		return nil, false, err
	}
	return journal, false, nil
}

func dataDirHasCurrentState(dir string) (bool, error) {
	for _, name := range []string{"input.wal", "outbox.wal", "checkpoint.json"} {
		info, err := os.Stat(filepath.Join(dir, name))
		if errors.Is(err, os.ErrNotExist) {
			continue
		}
		if err != nil {
			return false, err
		}
		if !info.IsDir() && info.Size() > 0 {
			return true, nil
		}
	}
	return false, nil
}

func repairMigrationTails(dir string) (int64, error) {
	var removed int64
	for _, name := range []string{"input.wal", "outbox.wal"} {
		n, err := replay.RepairFramedTail(filepath.Join(dir, name))
		removed += n
		if err != nil {
			return removed, err
		}
	}
	return removed, nil
}

// runV1Migration executes the staged driver. Every stage is idempotent:
//   - records are deduplicated by the ingest request-id/digest gate (and
//     recovered via WAL replay when the process restarted);
//   - frontier registrations already recovered from the WAL/checkpoint are
//     adopted at the same generation and position instead of re-registered;
//   - cursor seeding is monotonic and value-preserving;
//   - checkpoint and journal writes are atomic.
func (r *Runtime) runV1Migration(plan replay.V1MigrationPlan, journal *replay.MigrationJournal, journalPath, source string, resumed bool, hooks *MigrationHooks) (*MigrationReport, error) {
	// Stage 1: materialize records as current-format commands.
	for i, planned := range plan.Records {
		if _, err := r.Ingest(planned.Command); err != nil {
			return nil, fmt.Errorf("migrate record %d/%d %s: %w", i+1, len(plan.Records), planned.Command.ID, err)
		}
		journal.RecordsDone = i + 1
		journal.Stage = replay.MigrationStageRecords
		journal.UpdatedAt = r.clock().UnixNano()
		if err := replay.WriteMigrationJournal(journalPath, journal); err != nil {
			return nil, err
		}
		if hooks != nil && hooks.RecordStep != nil {
			if err := hooks.RecordStep(journal.RecordsDone, journal.RecordsTotal); err != nil {
				return nil, fmt.Errorf("migration interrupted at record boundary: %w", err)
			}
		}
	}

	// Stage 2: register legacy frontiers at generation 1 and let the engine
	// seal any windows the frontier positions already prove closed.
	for i, planned := range plan.Frontiers {
		if err := r.applyMigratedFrontier(planned); err != nil {
			return nil, fmt.Errorf("migrate frontier %s: %w", planned.Key, err)
		}
		journal.FrontiersDone = i + 1
		journal.Stage = replay.MigrationStageFrontiers
		journal.UpdatedAt = r.clock().UnixNano()
		if err := replay.WriteMigrationJournal(journalPath, journal); err != nil {
			return nil, err
		}
		if hooks != nil && hooks.FrontierStep != nil {
			if err := hooks.FrontierStep(journal.FrontiersDone, journal.FrontiersTotal); err != nil {
				return nil, fmt.Errorf("migration interrupted at frontier boundary: %w", err)
			}
		}
	}

	// Stage 3: make sure every reconstructed output has proof edges back to
	// the versioned v1 input refs that produced it.
	r.reconcileMigrationEvidence()

	// Stage 4: preserve consumer cursors with their original numeric meaning.
	for _, cursor := range plan.Cursors {
		r.outbox.SeedCursor(cursor.Name, 1, cursor.Position)
	}
	journal.Stage = replay.MigrationStageCursors
	journal.UpdatedAt = r.clock().UnixNano()
	if err := replay.WriteMigrationJournal(journalPath, journal); err != nil {
		return nil, err
	}

	// Stage 5: verify the migration invariants before publishing the
	// checkpoint that makes the directory reopenable as current state.
	if err := r.verifyV1Migration(plan); err != nil {
		return nil, err
	}

	// Stage 6: write the standard format-1 checkpoint binding gate, index,
	// frontiers, join state, outbox consumers (cursors) and evidence.
	checkpointPath, err := r.Checkpoint()
	if err != nil {
		return nil, err
	}
	journal.CheckpointOffset = r.wal.NextOffset() - 1
	journal.ConfirmedBatches = confirmedBatchIDs(r.outbox.Snapshot().Batches)
	journal.Stage = replay.MigrationStageCheckpoint
	journal.UpdatedAt = r.clock().UnixNano()
	if err := replay.WriteMigrationJournal(journalPath, journal); err != nil {
		return nil, err
	}

	// Stage 7: build the provenance report and mark the journal complete.
	report := r.buildMigrationReport(plan, journalPath, checkpointPath, source, resumed)
	journal.Stage = replay.MigrationStageDone
	journal.UpdatedAt = r.clock().UnixNano()
	if err := replay.WriteMigrationJournal(journalPath, journal); err != nil {
		return nil, err
	}
	report.Completed = true
	r.lastMigration.Store(report)
	return report, nil
}

// applyMigratedFrontier registers a planned frontier unless the recovered
// tracker already holds the identical generation/position (crash retry after
// WAL replay). A conflicting recovered value is an error rather than a
// silent overwrite.
func (r *Runtime) applyMigratedFrontier(planned replay.V1PlannedFrontier) error {
	r.mu.Lock()
	defer r.mu.Unlock()
	for _, partition := range r.frontiers.List() {
		if partition.Key() != planned.Key {
			continue
		}
		if partition.Generation != planned.Generation {
			return fmt.Errorf("recovered frontier %s generation %d conflicts with migration generation %d",
				planned.Key, partition.Generation, planned.Generation)
		}
		if partition.Position != planned.Position {
			return fmt.Errorf("recovered frontier %s position %d conflicts with v1 snapshot position %d",
				planned.Key, partition.Position, planned.Position)
		}
		return nil
	}
	command := FrontierCommand{
		Action:     "register",
		Side:       planned.Side,
		Source:     planned.Source,
		Partition:  planned.Partition,
		Generation: planned.Generation,
		Position:   planned.Position,
	}
	_, err := r.applyFrontierLocked(command)
	return err
}

func (r *Runtime) reconcileMigrationEvidence() {
	r.linkEvidence(r.joiner.Outputs())
}

// verifyV1Migration enforces the task's core invariants on the materialized
// state: exactly one active version per business identity, frontier positions
// preserved, cursor positions preserved, and proof edges for every output.
func (r *Runtime) verifyV1Migration(plan replay.V1MigrationPlan) error {
	indexSnapshot := r.index.Snapshot()
	if len(indexSnapshot.Histories) != len(plan.Records) {
		return fmt.Errorf("migration invariant violated: %d record histories for %d v1 records",
			len(indexSnapshot.Histories), len(plan.Records))
	}
	for _, planned := range plan.Records {
		id := planned.Command.ID
		history, ok := indexSnapshot.Histories[id.String()]
		if !ok {
			return fmt.Errorf("migration invariant violated: missing history for business identity %s", id.String())
		}
		if len(history.Versions) != 1 || history.Active != 0 {
			return fmt.Errorf("migration invariant violated: %s must have exactly one active version (got %d versions, active=%d)",
				id.String(), len(history.Versions), history.Active)
		}
		record := history.Versions[0]
		wantDeleted := planned.Command.Kind == domain.Delete
		if record.Version != 1 || record.Key != planned.Command.Key ||
			record.EventTime != planned.Command.EventTime || record.Deleted != wantDeleted {
			return fmt.Errorf("migration invariant violated: %s content did not preserve the v1 record", id.String())
		}
	}

	partitions := r.frontiers.Snapshot().Partitions
	for _, planned := range plan.Frontiers {
		partition, ok := partitions[planned.Key]
		if !ok {
			return fmt.Errorf("migration invariant violated: frontier %s missing", planned.Key)
		}
		if partition.Generation != planned.Generation || partition.Position != planned.Position {
			return fmt.Errorf("migration invariant violated: frontier %s changed (generation %d position %d)",
				planned.Key, partition.Generation, partition.Position)
		}
	}

	consumers := r.outbox.Snapshot().Consumers
	for _, cursor := range plan.Cursors {
		consumer, ok := consumers[cursor.Name]
		if !ok {
			return fmt.Errorf("migration invariant violated: consumer cursor %q missing", cursor.Name)
		}
		if consumer.AckBatch != cursor.Position {
			return fmt.Errorf("migration invariant violated: cursor %q is %d, v1 value %d",
				cursor.Name, consumer.AckBatch, cursor.Position)
		}
	}

	for _, output := range r.joiner.Outputs() {
		if output.Kind == domain.RetractOutput {
			continue
		}
		hasInputEdge := false
		for _, edge := range r.evidence.Around(output.ID) {
			if edge.To == output.ID && edge.Kind == "produced" {
				hasInputEdge = true
				break
			}
		}
		if !hasInputEdge {
			return fmt.Errorf("migration invariant violated: output %s has no explained input source", output.ID)
		}
	}
	return nil
}

func (r *Runtime) buildMigrationReport(plan replay.V1MigrationPlan, journalPath, checkpointPath, source string, resumed bool) *MigrationReport {
	outboxSnapshot := r.outbox.Snapshot()
	outputs := r.joiner.Outputs()
	report := &MigrationReport{
		SnapshotDigest: plan.Digest,
		Source:         source,
		DataDir:        r.config.DataDir,
		Resumed:        resumed,
		Records:        len(plan.Records),
		Frontiers:      len(plan.Frontiers),
		Cursors:        map[string]uint64{},
		Batches:        outboxSnapshot.Batches,
		Outputs:        outputs,
		JournalPath:    journalPath,
		CheckpointPath: checkpointPath,
	}
	for _, cursor := range plan.Cursors {
		report.Cursors[cursor.Name] = cursor.Position
	}
	for _, output := range outputs {
		provenance := OutputProvenance{OutputID: output.ID, Kind: string(output.Kind), Cause: output.Cause}
		if output.Left != nil {
			provenance.Left = output.Left.String()
			provenance.Inputs = append(provenance.Inputs, output.Left.String())
		}
		if output.Right != nil {
			provenance.Right = output.Right.String()
			provenance.Inputs = append(provenance.Inputs, output.Right.String())
		}
		sort.Strings(provenance.Inputs)
		report.Provenance = append(report.Provenance, provenance)
	}
	sort.Slice(report.Provenance, func(i, j int) bool { return report.Provenance[i].OutputID < report.Provenance[j].OutputID })
	return report
}

func confirmedBatchIDs(batches []publish.Batch) []uint64 {
	ids := make([]uint64, 0, len(batches))
	for _, batch := range batches {
		ids = append(ids, batch.ID)
	}
	return ids
}
