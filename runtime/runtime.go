package runtime

import (
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"sync"
	"time"

	"peggedstream/domain"
	"peggedstream/frontier"
	"peggedstream/ingest"
	"peggedstream/join"
	"peggedstream/publish"
	"peggedstream/replay"
	"peggedstream/temporal"
)

type Clock func() time.Time

type State struct {
	Gate     ingest.GateSnapshot     `json:"gate"`
	Index    temporal.IndexSnapshot  `json:"index"`
	Frontier frontier.Snapshot       `json:"frontier"`
	Join     join.Snapshot           `json:"join"`
	Outbox   publish.Snapshot        `json:"outbox"`
	Evidence replay.EvidenceSnapshot `json:"evidence"`
}

type Runtime struct {
	mu        sync.Mutex
	config    Config
	clock     Clock
	gate      *ingest.Gate
	journal   *ingest.Journal
	index     *temporal.Index
	frontiers *frontier.Tracker
	joiner    *join.Engine
	outbox    *publish.Outbox
	wal       *replay.WAL
	evidence  *replay.Evidence
	// covered is the boundary set of the last restored checkpoint. It seeds the
	// next checkpoint's proofs for partitions and offsets whose frames were
	// already truncated away and are therefore absent from the live WAL.
	covered *replay.Boundaries
	fatal   error
}

func Open(config Config, clock Clock) (*Runtime, error) {
	if err := config.Validate(); err != nil {
		return nil, err
	}
	if clock == nil {
		clock = time.Now
	}
	if err := os.MkdirAll(config.DataDir, 0o755); err != nil {
		return nil, err
	}
	wal, err := replay.OpenWAL(filepath.Join(config.DataDir, "input.wal"))
	if err != nil {
		return nil, err
	}
	store, err := publish.NewFileStore(filepath.Join(config.DataDir, "outbox.wal"))
	if err != nil {
		return nil, err
	}
	outbox, err := publish.Open(store)
	if err != nil {
		return nil, err
	}
	idx := temporal.NewIndex()
	frontiers := frontier.NewTracker()
	joiner, err := join.New(config.Window, config.Contract, idx, frontiers)
	if err != nil {
		return nil, err
	}
	r := &Runtime{config: config, clock: clock, gate: ingest.NewGate(), journal: &ingest.Journal{}, index: idx, frontiers: frontiers, joiner: joiner, outbox: outbox, wal: wal, evidence: replay.NewEvidence()}
	checkpointPath := filepath.Join(config.DataDir, "checkpoint.json")
	var covered uint64
	if _, err := os.Stat(checkpointPath); err == nil {
		covered, err = r.restoreCheckpoint(checkpointPath)
		if err != nil {
			return nil, err
		}
	} else if !errors.Is(err, os.ErrNotExist) {
		return nil, err
	}
	// Without a checkpoint there is no covered prefix, so a WAL whose base has
	// already advanced past offset 1 means covered frames were lost. Refuse to
	// replay from the middle rather than silently corrupting sequence state.
	if base := wal.BaseOffset(); covered == 0 && base > 1 {
		return nil, fmt.Errorf("wal base offset %d requires a checkpoint covering the missing input prefix, but none exists", base)
	}
	if err := r.replayAfter(covered); err != nil {
		return nil, err
	}
	return r, nil
}

func (r *Runtime) Ingest(command domain.Command) (publish.Batch, error) {
	r.mu.Lock()
	defer r.mu.Unlock()
	if r.fatal != nil {
		return publish.Batch{}, r.fatal
	}
	now := r.clock().UnixNano()
	gateBefore := r.gate.Snapshot()
	decision, err := r.gate.Decide(command)
	if err != nil {
		return publish.Batch{}, err
	}
	if decision.Duplicate {
		return publish.Batch{}, nil
	}
	if _, err = r.wal.Append("command", now, command); err != nil {
		r.gate.Restore(gateBefore)
		return publish.Batch{}, err
	}
	r.journal.Append(decision)
	indexBefore := r.index.Snapshot()
	joinBefore := r.joiner.Snapshot()
	outputs, err := r.joiner.Apply(domain.RecordFromCommand(command), now)
	if err != nil {
		r.fatal = errors.New("runtime requires reopen after a durable command could not be applied")
		return publish.Batch{}, err
	}
	batch, err := r.outbox.Commit(outputs, now)
	if err != nil {
		r.index = temporal.Restore(indexBefore)
		r.joiner, _ = join.New(r.config.Window, r.config.Contract, r.index, r.frontiers)
		r.joiner.Restore(joinBefore)
		r.fatal = errors.New("runtime requires reopen after durable input could not be published")
		return publish.Batch{}, err
	}
	r.linkEvidence(command, outputs)
	return batch, nil
}

type FrontierCommand struct {
	Action     string      `json:"action"`
	Side       domain.Side `json:"side"`
	Source     string      `json:"source"`
	Partition  string      `json:"partition"`
	Generation uint64      `json:"generation"`
	Position   int64       `json:"position"`
	IdleEpoch  uint64      `json:"idle_epoch,omitempty"`
	IdleUntil  int64       `json:"idle_until,omitempty"`
}

func (r *Runtime) ApplyFrontier(command FrontierCommand) (publish.Batch, error) {
	r.mu.Lock()
	defer r.mu.Unlock()
	if r.fatal != nil {
		return publish.Batch{}, r.fatal
	}
	now := r.clock().UnixNano()
	frontierBefore := r.frontiers.Snapshot()
	var err error
	switch command.Action {
	case "register":
		err = r.frontiers.Register(command.Side, command.Source, command.Partition, command.Generation, command.Position)
	case "advance":
		err = r.frontiers.Advance(command.Side, command.Source, command.Partition, command.Generation, command.Position)
	case "idle":
		err = r.frontiers.MarkIdle(command.Side, command.Source, command.Partition, command.Generation, command.IdleEpoch, command.IdleUntil)
	case "retire":
		err = r.frontiers.Retire(command.Side, command.Source, command.Partition, command.Generation)
	default:
		err = errors.New("unknown frontier action")
	}
	if err != nil {
		return publish.Batch{}, err
	}
	if _, err = r.wal.Append("frontier", now, command); err != nil {
		r.frontiers = frontier.Restore(frontierBefore)
		joinBefore := r.joiner.Snapshot()
		r.joiner, _ = join.New(r.config.Window, r.config.Contract, r.index, r.frontiers)
		r.joiner.Restore(joinBefore)
		return publish.Batch{}, err
	}
	joinBefore := r.joiner.Snapshot()
	outputs := r.joiner.SealEligible(now)
	batch, err := r.outbox.Commit(outputs, now)
	if err != nil {
		r.joiner.Restore(joinBefore)
		r.fatal = errors.New("runtime requires reopen after durable frontier could not be published")
		return publish.Batch{}, err
	}
	return batch, nil
}

func (r *Runtime) OpenConsumer(name string) publish.Consumer { return r.outbox.OpenConsumer(name) }
func (r *Runtime) Poll(name string, generation, after uint64, limit int) ([]publish.Batch, error) {
	return r.outbox.Poll(name, generation, after, limit)
}
func (r *Runtime) Ack(name string, generation, batch uint64) error {
	return r.outbox.Ack(name, generation, batch)
}
func (r *Runtime) Evidence(node string) []domain.EvidenceEdge { return r.evidence.Around(node) }
func (r *Runtime) Outputs() []domain.Output                   { return r.joiner.Outputs() }

// CheckpointReport describes the durable checkpoint and the truncation
// decision taken against it. When Truncated is false, RetainReason carries an
// actionable explanation and RetainFromOffset is the prefix that must be kept.
type CheckpointReport struct {
	Path             string `json:"path"`
	Truncated        bool   `json:"truncated"`
	RetainFromOffset uint64 `json:"retain_from_offset"`
	RetainedFrames   int    `json:"retained_frames"`
	RemovedFrames    int    `json:"removed_frames"`
	RetainReason     string `json:"retain_reason,omitempty"`
}

func (r *Runtime) Checkpoint() (CheckpointReport, error) {
	r.mu.Lock()
	defer r.mu.Unlock()
	if r.fatal != nil {
		return CheckpointReport{}, r.fatal
	}
	now := r.clock().UnixNano()
	state := State{Gate: r.gate.Snapshot(), Index: r.index.Snapshot(), Frontier: r.frontiers.Snapshot(), Join: r.joiner.Snapshot(), Outbox: r.outbox.Snapshot(), Evidence: r.evidence.Snapshot()}
	raw, err := json.Marshal(state)
	if err != nil {
		return CheckpointReport{}, err
	}
	boundaries, err := r.buildBoundariesLocked()
	if err != nil {
		return CheckpointReport{}, err
	}
	path := filepath.Join(r.config.DataDir, "checkpoint.json")
	checkpoint := replay.Checkpoint{Format: replay.FormatV2, WALOffset: boundaries.InputWALOffset, CreatedAt: now, State: raw, Boundaries: boundaries}
	if err = replay.WriteCheckpoint(path, checkpoint); err != nil {
		return CheckpointReport{}, err
	}
	// The durable boundary becomes the seed for the next checkpoint, even if
	// truncation is deferred or only partially removes the prefix.
	r.covered = boundaries

	// The checkpoint is durable. Only now do we consult the truncation gate:
	// a lagging proof must never lose the checkpoint, it only keeps the prefix.
	report := CheckpointReport{Path: path, RetainFromOffset: 1}
	if err = validateBoundaries(boundaries, r.gate.Snapshot(), r.frontiers.Snapshot(), r.index.Snapshot(), r.joiner.Snapshot(), r.outbox.Snapshot()); err != nil {
		report.Truncated = false
		report.RetainReason = err.Error()
		return report, nil
	}
	keepFrom := boundaries.InputWALOffset + 1
	result, err := r.wal.TruncatePrefix(keepFrom)
	if err != nil {
		// Truncation failure leaves the durable checkpoint fully valid; reopen
		// replays the retained tail. Surface the cause so the caller can act.
		report.Truncated = false
		report.RetainReason = "wal truncation failed: " + err.Error()
		return report, nil
	}
	report.Truncated = result.RemovedFrames > 0
	report.RetainFromOffset = result.KeptFromOffset
	report.RetainedFrames = result.KeptFrames
	report.RemovedFrames = result.RemovedFrames
	return report, nil
}

func (r *Runtime) restoreCheckpoint(path string) (uint64, error) {
	checkpoint, err := replay.ReadCheckpoint(path)
	if err != nil {
		return 0, err
	}
	var state State
	if err = json.Unmarshal(checkpoint.State, &state); err != nil {
		return 0, err
	}
	// Durable batches are authoritative: they are the outbox WAL's source of
	// truth and must never be replaced by the (possibly stale) checkpoint copy.
	// Consumer positions are in-memory state that only the checkpoint carries,
	// so they are adopted from there. Refuse to recover if the checkpoint
	// claims output the durable outbox no longer has.
	persisted := r.outbox.Snapshot()
	durableIDs := map[string]struct{}{}
	for _, batch := range persisted.Batches {
		for _, event := range batch.Events {
			durableIDs[event.ID] = struct{}{}
		}
	}
	for _, batch := range state.Outbox.Batches {
		for _, event := range batch.Events {
			if _, ok := durableIDs[event.ID]; !ok {
				return 0, fmt.Errorf("checkpoint references output %s that is absent from the durable outbox", event.ID)
			}
		}
	}
	mergedOutbox := publish.Snapshot{Batches: persisted.Batches, Consumers: state.Outbox.Consumers}
	r.gate.Restore(state.Gate)
	r.index = temporal.Restore(state.Index)
	r.frontiers = frontier.Restore(state.Frontier)
	r.joiner, err = join.New(r.config.Window, r.config.Contract, r.index, r.frontiers)
	if err != nil {
		return 0, err
	}
	r.joiner.Restore(state.Join)
	r.outbox.Restore(mergedOutbox)
	r.evidence.Restore(state.Evidence)

	// The WAL must still contain every frame the checkpoint did not cover.
	// A base offset beyond the checkpoint means a covered prefix vanished
	// without its checkpoint proof; that is unrecoverable, not a silent replay.
	base := r.wal.BaseOffset()
	if base > checkpoint.WALOffset+1 {
		return 0, fmt.Errorf("wal base offset %d is ahead of checkpoint offset %d; required input prefix is missing", base, checkpoint.WALOffset)
	}
	if checkpoint.Boundaries != nil {
		if err = validateBoundaries(checkpoint.Boundaries, r.gate.Snapshot(), r.frontiers.Snapshot(), r.index.Snapshot(), r.joiner.Snapshot(), r.outbox.Snapshot()); err != nil {
			return 0, fmt.Errorf("checkpoint boundaries are inconsistent with durable state: %w", err)
		}
		r.covered = checkpoint.Boundaries
	}
	return checkpoint.WALOffset, nil
}

func (r *Runtime) replayAfter(offset uint64) error {
	frames, err := r.wal.ReadAll()
	if err != nil {
		return err
	}
	for _, frame := range frames {
		if frame.Offset <= offset {
			continue
		}
		var outputs []domain.Output
		switch frame.Kind {
		case "command":
			var command domain.Command
			if err := json.Unmarshal(frame.Data, &command); err != nil {
				return err
			}
			decision, err := r.gate.Decide(command)
			if err != nil {
				return err
			}
			if decision.Duplicate {
				continue
			}
			r.journal.Append(decision)
			outputs, err = r.joiner.Apply(domain.RecordFromCommand(command), frame.At)
			if err != nil {
				return err
			}
			r.linkEvidence(command, outputs)
		case "frontier":
			var command FrontierCommand
			if err := json.Unmarshal(frame.Data, &command); err != nil {
				return err
			}
			var applyErr error
			switch command.Action {
			case "register":
				applyErr = r.frontiers.Register(command.Side, command.Source, command.Partition, command.Generation, command.Position)
			case "advance":
				applyErr = r.frontiers.Advance(command.Side, command.Source, command.Partition, command.Generation, command.Position)
			case "idle":
				applyErr = r.frontiers.MarkIdle(command.Side, command.Source, command.Partition, command.Generation, command.IdleEpoch, command.IdleUntil)
			case "retire":
				applyErr = r.frontiers.Retire(command.Side, command.Source, command.Partition, command.Generation)
			default:
				applyErr = errors.New("unknown frontier action in wal")
			}
			if applyErr != nil {
				return applyErr
			}
			outputs = r.joiner.SealEligible(frame.At)
		default:
			return errors.New("unknown wal frame kind")
		}
		var missing []domain.Output
		for _, output := range outputs {
			if !r.outbox.ContainsOutput(output.ID) {
				missing = append(missing, output)
			}
		}
		if _, err := r.outbox.Commit(missing, frame.At); err != nil {
			return err
		}
	}
	return nil
}

func (r *Runtime) linkEvidence(_ domain.Command, outputs []domain.Output) {
	for _, output := range outputs {
		refs := []*domain.RecordRef{output.Left, output.Right}
		for _, ref := range refs {
			if ref != nil {
				r.evidence.Add(domain.EvidenceEdge{From: ref.String(), To: output.ID, Kind: "produced"})
			}
		}
		if output.Retracts != "" {
			r.evidence.Add(domain.EvidenceEdge{From: output.ID, To: output.Retracts, Kind: "retracts"})
		}
	}
}
