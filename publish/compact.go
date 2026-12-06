package publish

import (
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"sort"

	"peggedstream/domain"
)

// ReclaimUnit is the compact evidence retained after a batch body is reclaimed.
// The full output payload is gone; the digest anchors the original frame content
// while refs and retracts still explain the input, replacement and retraction edges.
type ReclaimUnit struct {
	OutputID  string            `json:"output_id"`
	Kind      domain.OutputKind `json:"kind"`
	Left      *domain.RecordRef `json:"left,omitempty"`
	Right     *domain.RecordRef `json:"right,omitempty"`
	Retracts  string            `json:"retracts,omitempty"`
	Cause     string            `json:"cause"`
	CreatedAt int64             `json:"created_at"`
	Digest    string            `json:"digest"`
}

// CompactMarker is a durable frame declaring that batches up to HighWater (a
// contiguous prefix) have had their bodies replaced by compact units. It is
// fsynced before any in-memory state changes, so a crash after the marker is on
// disk but before the state update simply re-applies the same marker on reopen.
type CompactMarker struct {
	HighWater   uint64        `json:"high_water"`
	ReclaimedAt int64         `json:"reclaimed_at"`
	Units       []ReclaimUnit `json:"units"`
}

// ReclaimReport summarises one reclaim pass.
type ReclaimReport struct {
	ReclaimedBatches int    `json:"reclaimed_batches"`
	ReclaimedEvents  int    `json:"reclaimed_events"`
	RetainedUnits    int    `json:"retained_units"`
	HighWater        uint64 `json:"high_water"`
	StoppedAtBatch   uint64 `json:"stopped_at_batch,omitempty"`
	StopReason       string `json:"stop_reason,omitempty"`
}

// outputDigest fingerprints the original output body so a reclaimed record can
// still be tied to the exact bytes that were published.
func outputDigest(output domain.Output) string {
	raw, err := json.Marshal(output)
	if err != nil {
		return ""
	}
	sum := sha256.Sum256(raw)
	return hex.EncodeToString(sum[:])
}

func unitFromOutput(output domain.Output) ReclaimUnit {
	return ReclaimUnit{
		OutputID:  output.ID,
		Kind:      output.Kind,
		Left:      output.Left,
		Right:     output.Right,
		Retracts:  output.Retracts,
		Cause:     output.Cause,
		CreatedAt: output.CreatedAt,
		Digest:    outputDigest(output),
	}
}

// reclaimEligibleLocked decides whether a whole batch can leave the live log.
//
// All three mandated conditions must hold:
//  1. every registered consumer has advanced past the batch (min ack watermark);
//  2. none of the batch's outputs is still an active join result;
//  3. every retraction in the batch points at a target already held by compact
//     evidence, so later revisions can still reconstruct the retraction chain.
func (o *Outbox) reclaimEligibleLocked(batch Batch, watermark uint64, activeIDs map[string]struct{}, pending map[string]struct{}) (string, bool) {
	if batch.ID > watermark {
		return "consumer-watermark", false
	}
	for _, event := range batch.Events {
		if _, active := activeIDs[event.ID]; active {
			return "active-output:" + event.ID, false
		}
		if event.Retracts != "" {
			if _, retained := o.compact[event.Retracts]; retained {
				continue
			}
			if _, inThisPass := pending[event.Retracts]; inThisPass {
				continue
			}
			return "retraction-target-missing:" + event.Retracts, false
		}
	}
	return "", true
}

// Reclaim moves every safely reclaimable prefix batch out of the live log into
// compact evidence. Reclamation stops at the first ineligible batch because the
// durable log is a contiguous prefix and gaps would strand later batches.
//
// The log is atomically rewritten (temp file, fsync, rename) with the surviving
// batches and a marker covering the whole compacted prefix, before any in-memory
// body is dropped. A crash before the rename leaves the old complete log and the
// next reopen resumes; a crash after it finds compact evidence already durable.
func (o *Outbox) Reclaim(now int64, activeIDs map[string]struct{}) (ReclaimReport, error) {
	o.mu.Lock()
	defer o.mu.Unlock()

	watermark := o.ackWatermarkLocked()
	report := ReclaimReport{HighWater: o.reclaimedThrough}
	if len(o.batches) == 0 {
		report.RetainedUnits = len(o.compact)
		return report, nil
	}
	if activeIDs == nil {
		activeIDs = map[string]struct{}{}
	}

	var marker CompactMarker
	marker.HighWater = o.reclaimedThrough
	marker.ReclaimedAt = now

	// Targets compacted earlier in this same pass are valid retraction targets
	// for later batches, so track them alongside the durable compact index.
	pendingUnits := map[string]struct{}{}

	kept := 0
	for ; kept < len(o.batches); kept++ {
		batch := o.batches[kept]
		if reason, ok := o.reclaimEligibleLocked(batch, watermark, activeIDs, pendingUnits); !ok {
			report.StoppedAtBatch = batch.ID
			report.StopReason = reason
			break
		}
		for _, event := range batch.Events {
			unit := unitFromOutput(event)
			marker.Units = append(marker.Units, unit)
			pendingUnits[event.ID] = struct{}{}
		}
		marker.HighWater = batch.ID
	}

	if marker.HighWater == o.reclaimedThrough {
		report.RetainedUnits = len(o.compact)
		return report, nil
	}

	// Durable order: rewritten log first (marker + surviving bodies), memory
	// second. The marker carries every compacted unit, including units retained
	// by earlier passes, so the new file is self-contained.
	allUnits := make([]ReclaimUnit, 0, len(o.compact)+len(marker.Units))
	for _, unit := range o.compact {
		allUnits = append(allUnits, unit)
	}
	allUnits = append(allUnits, marker.Units...)
	marker.Units = allUnits
	survivors := append([]Batch(nil), o.batches[kept:]...)
	if err := o.store.Rewrite(survivors, &marker); err != nil {
		return ReclaimReport{}, err
	}
	o.applyMarkerLocked(marker)

	report.ReclaimedBatches = kept
	for i := 0; i < kept; i++ {
		report.ReclaimedEvents += len(o.batches[i].Events)
	}
	o.batches = survivors
	report.HighWater = o.reclaimedThrough
	report.RetainedUnits = len(o.compact)
	return report, nil
}

// applyMarkerLocked folds a durable compact marker into the in-memory index.
// Replays (including reopen) route through the same path so resume is identical
// to a fresh reclaim.
func (o *Outbox) applyMarkerLocked(marker CompactMarker) {
	if marker.HighWater <= o.reclaimedThrough {
		return
	}
	for _, unit := range marker.Units {
		o.compact[unit.OutputID] = unit
	}
	o.reclaimedThrough = marker.HighWater
}

// ackWatermarkLocked is the minimum ack position across every registered
// consumer generation. A fast consumer can never pull the watermark past a slow
// one: the slowest reader owns the reclaim boundary.
func (o *Outbox) ackWatermarkLocked() uint64 {
	watermark := uint64(0)
	first := true
	for _, c := range o.consumers {
		if first || c.AckBatch < watermark {
			watermark = c.AckBatch
		}
		first = false
	}
	if first {
		// With no consumers at all, nothing has read the log: keep everything.
		return 0
	}
	return watermark
}

// ReclaimedThrough is the highest batch id whose body has been compacted.
func (o *Outbox) ReclaimedThrough() uint64 {
	o.mu.RLock()
	defer o.mu.RUnlock()
	return o.reclaimedThrough
}

// CompactUnit returns the compact evidence for a reclaimed output and whether
// it exists.
func (o *Outbox) CompactUnit(outputID string) (ReclaimUnit, bool) {
	o.mu.RLock()
	defer o.mu.RUnlock()
	unit, ok := o.compact[outputID]
	return unit, ok
}

// CompactUnits lists retained compact evidence in stable output-id order. It is
// the post-reclaim explanation of input, replacement and retraction relations.
func (o *Outbox) CompactUnits() []ReclaimUnit {
	o.mu.RLock()
	defer o.mu.RUnlock()
	out := make([]ReclaimUnit, 0, len(o.compact))
	for _, unit := range o.compact {
		out = append(out, unit)
	}
	sort.Slice(out, func(i, j int) bool { return out[i].OutputID < out[j].OutputID })
	return out
}

// LiveBatches returns the batches still holding full bodies, in id order.
func (o *Outbox) LiveBatches() []Batch {
	o.mu.RLock()
	defer o.mu.RUnlock()
	out := make([]Batch, len(o.batches))
	for i, b := range o.batches {
		out[i] = cloneBatch(b)
	}
	return out
}

var errCompactMarkerOutOfOrder = errors.New("compaction marker high_water moved backwards")
