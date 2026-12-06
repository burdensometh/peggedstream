package runtime

import (
	"encoding/json"
	"errors"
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
	fatal     error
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

// Reclaim attempts safe outbox reclamation. A batch body is dropped only when
// (1) every consumer generation has acknowledged past it, (2) none of its
// outputs remains an active join result, and (3) every retraction it carries
// already has compact evidence for its target. Everything dropped remains
// explainable through the retained compact units.
func (r *Runtime) Reclaim() (publish.ReclaimReport, error) {
	r.mu.Lock()
	defer r.mu.Unlock()
	if r.fatal != nil {
		return publish.ReclaimReport{}, r.fatal
	}
	return r.outbox.Reclaim(r.clock().UnixNano(), r.joiner.ActiveIDs())
}

// ReclaimedThrough reports the highest compacted batch id.
func (r *Runtime) ReclaimedThrough() uint64 { return r.outbox.ReclaimedThrough() }

// CompactUnits exposes the compact evidence for reclaimed outputs.
func (r *Runtime) CompactUnits() []publish.ReclaimUnit { return r.outbox.CompactUnits() }

// LookupOutput explains an output id whether it is live or has been reclaimed:
// a live body is returned directly; a reclaimed id resolves to its compact unit.
func (r *Runtime) LookupOutput(id string) (publish.ReclaimUnit, bool) {
	return r.outbox.CompactUnit(id)
}

// ConsumersList exposes registered consumer generations and ack positions.
func (r *Runtime) ConsumersList() []publish.Consumer { return r.outbox.Consumers() }

func (r *Runtime) Checkpoint() (string, error) {
	r.mu.Lock()
	defer r.mu.Unlock()
	if r.fatal != nil {
		return "", r.fatal
	}
	now := r.clock().UnixNano()
	state := State{Gate: r.gate.Snapshot(), Index: r.index.Snapshot(), Frontier: r.frontiers.Snapshot(), Join: r.joiner.Snapshot(), Outbox: r.outbox.Snapshot(), Evidence: r.evidence.Snapshot()}
	raw, err := json.Marshal(state)
	if err != nil {
		return "", err
	}
	path := filepath.Join(r.config.DataDir, "checkpoint.json")
	err = replay.WriteCheckpoint(path, replay.Checkpoint{Format: 1, WALOffset: r.wal.NextOffset() - 1, CreatedAt: now, State: raw})
	return path, err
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
	// The durable outbox log (live bodies plus compaction markers rebuilt
	// during Open) is the authority for published state; the checkpoint cannot
	// resurrect reclaimed bodies. Consumer ack positions are still rehydrated
	// from the checkpoint so reclaim watermarks survive a restart.
	r.gate.Restore(state.Gate)
	r.index = temporal.Restore(state.Index)
	r.frontiers = frontier.Restore(state.Frontier)
	r.joiner, err = join.New(r.config.Window, r.config.Contract, r.index, r.frontiers)
	if err != nil {
		return 0, err
	}
	r.joiner.Restore(state.Join)
	r.outbox.RestoreConsumers(state.Outbox.Consumers)
	r.evidence.Restore(state.Evidence)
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
