package runtime

import (
	"encoding/json"
	"fmt"
	"sort"
	"strings"

	"peggedstream/domain"
	"peggedstream/frontier"
	"peggedstream/ingest"
	"peggedstream/join"
	"peggedstream/publish"
	"peggedstream/replay"
	"peggedstream/temporal"
)

// partitionToken is the compact "side/source/partition" key shared by the
// ingest gate and the frontier tracker.
func partitionToken(side domain.Side, source, partition string) string {
	return string(side) + "/" + source + "/" + partition
}

// splitPartitionToken reverses partitionToken. The token form is produced
// internally so a malformed entry means checkpoint corruption.
func splitPartitionToken(token string) (side domain.Side, source, partition string, err error) {
	parts := strings.SplitN(token, "/", 3)
	if len(parts) != 3 || parts[1] == "" || parts[2] == "" {
		return "", "", "", fmt.Errorf("malformed partition key %q", token)
	}
	parsed, err := domain.ParseSide(parts[0])
	if err != nil {
		return "", "", "", err
	}
	return parsed, parts[1], parts[2], nil
}

// buildBoundariesLocked collects the four proof families that describe what
// the about-to-be-written checkpoint actually covers. The caller holds r.mu.
func (r *Runtime) buildBoundariesLocked() (*replay.Boundaries, error) {
	frames, err := r.wal.ReadAll()
	if err != nil {
		return nil, err
	}
	// Seed coverage from the prior checkpoint so partitions whose frames were
	// already truncated retain a valid frame offset across restarts.
	prior := map[string]replay.PartitionProof{}
	var inputOffset uint64
	if r.covered != nil {
		inputOffset = r.covered.InputWALOffset
		for _, proof := range r.covered.Inputs {
			prior[partitionToken(domain.Side(proof.Side), proof.Source, proof.Partition)] = proof
		}
	}
	type frameCounter struct {
		lastOff uint64
	}
	counters := map[string]*frameCounter{}
	for _, frame := range frames {
		if frame.Offset > inputOffset {
			inputOffset = frame.Offset
		}
		if frame.Kind != "command" {
			continue
		}
		var command domain.Command
		if err := json.Unmarshal(frame.Data, &command); err != nil {
			return nil, fmt.Errorf("decode input frame %d: %w", frame.Offset, err)
		}
		token := partitionToken(command.ID.Side, command.ID.Source, command.ID.Partition)
		c := counters[token]
		if c == nil {
			c = &frameCounter{}
			counters[token] = c
		}
		c.lastOff = frame.Offset
	}

	gate := r.gate.Snapshot()
	tokens := make([]string, 0, len(gate.LastSequence))
	seen := map[string]struct{}{}
	for token := range gate.LastSequence {
		tokens = append(tokens, token)
		seen[token] = struct{}{}
	}
	for token := range counters {
		if _, ok := seen[token]; !ok {
			tokens = append(tokens, token)
		}
	}
	sort.Strings(tokens)

	inputProofs := make([]replay.PartitionProof, 0, len(tokens))
	for _, token := range tokens {
		side, source, partition, err := splitPartitionToken(token)
		if err != nil {
			return nil, err
		}
		proof := replay.PartitionProof{Side: string(side), Source: source, Partition: partition, LastSequence: gate.LastSequence[token]}
		if c := counters[token]; c != nil {
			// A live frame is the most recent authority for this partition.
			proof.LastWALOffset = c.lastOff
		} else if old, ok := prior[token]; ok {
			// This partition's frames are already covered by a prior checkpoint
			// and physically truncated; retain the historical frame offset.
			proof.LastWALOffset = old.LastWALOffset
		}
		inputProofs = append(inputProofs, proof)
	}

	frontierParts := r.frontiers.List()
	frontierProofs := make([]replay.FrontierProof, 0, len(frontierParts))
	for _, p := range frontierParts {
		frontierProofs = append(frontierProofs, replay.FrontierProof{
			Key: p.Key(), Side: string(p.Side), Source: p.Source, Partition: p.Name,
			Generation: p.Generation, Position: p.Position, IdleEpoch: p.IdleEpoch,
			IdleUntil: p.IdleUntil, Retired: p.Retired,
		})
	}

	joinSnap := r.joiner.Snapshot()
	outputIDs := make([]string, 0, len(joinSnap.ActiveOutputs)+len(joinSnap.Retractions))
	for id := range joinSnap.ActiveOutputs {
		outputIDs = append(outputIDs, id)
	}
	for id := range joinSnap.Retractions {
		outputIDs = append(outputIDs, id)
	}
	sort.Strings(outputIDs)

	outboxSnap := r.outbox.Snapshot()
	consumers := make([]replay.ConsumerProof, 0, len(outboxSnap.Consumers))
	names := make([]string, 0, len(outboxSnap.Consumers))
	for name := range outboxSnap.Consumers {
		names = append(names, name)
	}
	sort.Strings(names)
	for _, name := range names {
		c := outboxSnap.Consumers[name]
		consumers = append(consumers, replay.ConsumerProof{Name: c.Name, Generation: c.Generation, AckBatch: c.AckBatch})
	}

	return &replay.Boundaries{
		InputWALOffset: inputOffset,
		Inputs:         inputProofs,
		Frontiers:      frontierProofs,
		Outputs:        replay.OutputProof{LastBatchID: r.outbox.DurableHighWatermark(), OutputIDs: outputIDs},
		Consumers:      consumers,
	}, nil
}

// validateBoundaries is the truncation gate. It returns nil only when every
// boundary is consistent with the live, durable state. A returned error is an
// actionable reason the covered prefix must be retained. The same check runs
// at recovery so a corrupted or hand-edited checkpoint cannot authorize an
// unsafe truncation after a restart.
func validateBoundaries(
	boundaries *replay.Boundaries,
	gate ingest.GateSnapshot,
	frontierSnap frontier.Snapshot,
	indexSnap temporal.IndexSnapshot,
	joinSnap join.Snapshot,
	outboxSnap publish.Snapshot,
) error {
	if boundaries == nil {
		return fmt.Errorf("checkpoint carries no boundaries; retain the full input prefix until a checkpoint with proofs is written")
	}

	// 1. Input partition proofs must match the sealed sequence recorded by the
	//    ingest gate, and every gate partition must carry a proof. The frame
	//    offsets are derived from the live WAL by the builder and must not
	//    overrun the covered boundary.
	seenPartition := map[string]struct{}{}
	for _, proof := range boundaries.Inputs {
		token := partitionToken(domain.Side(proof.Side), proof.Source, proof.Partition)
		seenPartition[token] = struct{}{}
		if !domain.Side(proof.Side).Valid() || proof.Source == "" || proof.Partition == "" {
			return fmt.Errorf("input proof for %q is malformed; retain the full input prefix", token)
		}
		if gate.LastSequence[token] != proof.LastSequence {
			return fmt.Errorf("input proof for %q is behind the sealed sequence %d (proof says %d); advance the frontier/checkpoint and retain the input prefix through offset %d", token, gate.LastSequence[token], proof.LastSequence, proof.LastWALOffset)
		}
		if proof.LastSequence > 0 && proof.LastWALOffset == 0 {
			return fmt.Errorf("input proof for %q seals sequence %d without a frame offset; retain the full input prefix until the proof is rebuilt", token, proof.LastSequence)
		}
		if proof.LastWALOffset > boundaries.InputWALOffset {
			return fmt.Errorf("input proof for %q points beyond the covered WAL offset %d; retain the full input prefix", token, boundaries.InputWALOffset)
		}
	}
	for token, seq := range gate.LastSequence {
		if _, ok := seenPartition[token]; !ok {
			return fmt.Errorf("partition %s with sealed sequence %d has no checkpoint input proof; retain the full input prefix until it is covered", token, seq)
		}
	}

	// 2. Frontier proofs must equal the live frontier state exactly.
	if len(boundaries.Frontiers) != len(frontierSnap.Partitions) {
		return fmt.Errorf("frontier proof covers %d partitions but live state has %d; retain the input prefix until the frontier is re-checkpointed", len(boundaries.Frontiers), len(frontierSnap.Partitions))
	}
	for _, proof := range boundaries.Frontiers {
		live, ok := frontierSnap.Partitions[proof.Key]
		if !ok {
			return fmt.Errorf("frontier proof references unknown partition %q; retain the input prefix", proof.Key)
		}
		if live.Generation != proof.Generation || live.Position != proof.Position || live.IdleEpoch != proof.IdleEpoch || live.IdleUntil != proof.IdleUntil || live.Retired != proof.Retired {
			return fmt.Errorf("frontier proof for %q is behind live state; advance the frontier and retain the input prefix through offset %d", proof.Key, boundaries.InputWALOffset)
		}
	}

	// 3. Every output referenced by the join state must be durable in the
	//    outbox, and the outbox must have reached at least the checkpoint's
	//    proof high-water mark. At recovery the outbox may have grown through
	//    tail replay, so durable HWM >= proof HWM is expected and safe; a proof
	//    HWM beyond what is durable means the checkpoint claims vanished
	//    output. Deleting producing frames could otherwise orphan/replay output.
	durableHWM := uint64(len(outboxSnap.Batches))
	if boundaries.Outputs.LastBatchID > durableHWM {
		return fmt.Errorf("output proof high-water mark %d exceeds the durable outbox batch %d; retain the full input prefix until output durability is restored", boundaries.Outputs.LastBatchID, durableHWM)
	}
	durableIDs := map[string]struct{}{}
	for _, batch := range outboxSnap.Batches {
		for _, event := range batch.Events {
			durableIDs[event.ID] = struct{}{}
		}
	}
	referenced := append(append([]string{}, mapKeys(joinSnap.ActiveOutputs)...), mapKeys(joinSnap.Retractions)...)
	proofIDs := make(map[string]struct{}, len(boundaries.Outputs.OutputIDs))
	for _, id := range boundaries.Outputs.OutputIDs {
		proofIDs[id] = struct{}{}
		if _, ok := durableIDs[id]; !ok {
			return fmt.Errorf("checkpoint output proof references %s which is not durable in the outbox; retain the producing input prefix", id)
		}
	}
	for _, id := range referenced {
		if _, ok := durableIDs[id]; !ok {
			return fmt.Errorf("referenced output %s is not durable in the outbox; retain the producing input prefix until it is published", id)
		}
		if _, ok := proofIDs[id]; !ok {
			return fmt.Errorf("referenced output %s is missing from the checkpoint output proof; retain the input prefix until the proof is rebuilt", id)
		}
	}

	// 4. Pending (not-yet-sealed) records must still be fully reconstructable
	//    from the checkpoint index, or their frames would be lost on truncate.
	indexRefs := indexRecordRefs(indexSnap)
	for ref := range joinSnap.Pending {
		if _, ok := indexRefs[ref]; !ok {
			return fmt.Errorf("pending record %s is not sealed in the checkpoint index; retain its input frame until the join settles", ref)
		}
	}

	// 5. Consumer positions must be durable and must not point past the
	//    outbox; an acknowledged batch can never be redelivered after truncate.
	liveConsumers := outboxSnap.Consumers
	if len(boundaries.Consumers) != len(liveConsumers) {
		return fmt.Errorf("consumer proof covers %d consumers but live state has %d; retain the input prefix until consumers are re-checkpointed", len(boundaries.Consumers), len(liveConsumers))
	}
	for _, proof := range boundaries.Consumers {
		live, ok := liveConsumers[proof.Name]
		if !ok {
			return fmt.Errorf("consumer proof references unknown consumer %q; retain the input prefix", proof.Name)
		}
		if live.Generation != proof.Generation || live.AckBatch != proof.AckBatch {
			return fmt.Errorf("consumer position proof for %q is behind live state; re-checkpoint and retain the input prefix", proof.Name)
		}
		if proof.AckBatch > durableHWM {
			return fmt.Errorf("consumer %q acknowledges batch %d beyond durable outbox %d; retain the input prefix", proof.Name, proof.AckBatch, durableHWM)
		}
	}
	return nil
}

func mapKeys(m map[string]domain.Output) []string {
	out := make([]string, 0, len(m))
	for k := range m {
		out = append(out, k)
	}
	return out
}

// indexRecordRefs builds the set of record refs (identity@version) that the
// checkpoint index can reconstruct without any input frame.
func indexRecordRefs(snap temporal.IndexSnapshot) map[string]struct{} {
	out := map[string]struct{}{}
	for _, history := range snap.Histories {
		for _, record := range history.Versions {
			ref := domain.RecordRef{ID: record.ID, Version: record.Version}
			out[ref.String()] = struct{}{}
		}
	}
	return out
}
