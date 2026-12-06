package replay

import (
	"bytes"
	"crypto/sha256"
	"encoding/binary"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"os"
	"sort"
	"strings"

	"peggedstream/domain"
)

// V1Format is the only legacy snapshot format accepted by the migrator.
const V1Format = "peggedstream-v1"

// ErrV1Snapshot marks every rejection of a legacy snapshot: malformed JSON,
// unknown format, or semantic incompleteness (missing keys, gaps, ambiguous
// identities, unparsable frontier keys, ...).
var ErrV1Snapshot = errors.New("invalid peggedstream v1 snapshot")

// V1ValidationError describes a semantically invalid legacy snapshot.
type V1ValidationError struct {
	Field  string
	Reason string
}

func (e *V1ValidationError) Error() string {
	if e.Field == "" {
		return fmt.Sprintf("%s: %s", ErrV1Snapshot, e.Reason)
	}
	return fmt.Sprintf("%s: field %q: %s", ErrV1Snapshot, e.Field, e.Reason)
}

// Unwrap allows errors.Is(err, ErrV1Snapshot).
func (e *V1ValidationError) Unwrap() error { return ErrV1Snapshot }

func v1Invalid(field, reason string) error {
	return &V1ValidationError{Field: field, Reason: reason}
}

// DecodeV1Strict parses a legacy snapshot with no unknown fields and no
// trailing documents, then applies the full semantic validation used by the
// migration path. Use it for anything that must refuse corrupt or incomplete
// production snapshots.
func DecodeV1Strict(raw []byte) (V1Snapshot, error) {
	decoder := json.NewDecoder(bytes.NewReader(raw))
	decoder.DisallowUnknownFields()
	var snapshot V1Snapshot
	if err := decoder.Decode(&snapshot); err != nil {
		return snapshot, fmt.Errorf("%w: json decode: %v", ErrV1Snapshot, err)
	}
	var trailing json.RawMessage
	if err := decoder.Decode(&trailing); !errors.Is(err, io.EOF) {
		if err == nil {
			return snapshot, fmt.Errorf("%w: trailing data after v1 snapshot document", ErrV1Snapshot)
		}
		return snapshot, fmt.Errorf("%w: trailing json: %v", ErrV1Snapshot, err)
	}
	if err := ValidateV1(snapshot); err != nil {
		return snapshot, err
	}
	return snapshot, nil
}

// ValidateV1 checks the semantic invariants a v1 snapshot must satisfy before
// it can be reopened by the current service:
//
//   - format is exactly peggedstream-v1;
//   - every record has a known side, non-empty source/partition/join key and a
//     positive sequence; deleted records carry no payload;
//   - record identities are unique and each partition's sequences are the
//     contiguous run 1..N (the same first-seen invariant the ingest gate
//     enforces);
//   - frontier map keys parse as side/source/partition with a known side;
//   - consumer cursor names are non-empty.
func ValidateV1(snapshot V1Snapshot) error {
	if snapshot.Format != V1Format {
		return v1Invalid("format", fmt.Sprintf("must be %q, got %q", V1Format, snapshot.Format))
	}
	type partitionIdentity struct {
		side      domain.Side
		source    string
		partition string
	}
	sequences := map[partitionIdentity]map[uint64]struct{}{}
	identities := map[domain.RecordID]int{}
	for i, record := range snapshot.Records {
		where := fmt.Sprintf("records[%d]", i)
		side, err := domain.ParseSide(record.Side)
		if err != nil {
			return v1Invalid(where+".side", err.Error())
		}
		if strings.TrimSpace(record.Source) == "" {
			return v1Invalid(where+".source", "source is required")
		}
		if strings.TrimSpace(record.Partition) == "" {
			return v1Invalid(where+".partition", "partition is required")
		}
		if record.Sequence == 0 {
			return v1Invalid(where+".sequence", "sequence starts at one")
		}
		if strings.TrimSpace(record.Key) == "" {
			return v1Invalid(where+".key", "join key is required")
		}
		if record.Deleted && len(record.Payload) != 0 {
			return v1Invalid(where+".payload", "deleted record cannot carry a payload")
		}
		id := domain.RecordID{Side: side, Source: record.Source, Partition: record.Partition, Sequence: record.Sequence}
		if err := id.Validate(); err != nil {
			return v1Invalid(where, err.Error())
		}
		if prev, ok := identities[id]; ok {
			return v1Invalid(where, fmt.Sprintf("duplicate business identity %s (also at records[%d]); each identity must have exactly one active version", id.String(), prev))
		}
		identities[id] = i
		pk := partitionIdentity{side: side, source: record.Source, partition: record.Partition}
		if sequences[pk] == nil {
			sequences[pk] = map[uint64]struct{}{}
		}
		sequences[pk][record.Sequence] = struct{}{}
	}
	for pk, seen := range sequences {
		expected := uint64(len(seen))
		for seq := uint64(1); seq <= expected; seq++ {
			if _, ok := seen[seq]; !ok {
				return v1Invalid("records", fmt.Sprintf(
					"partition %s/%s/%s has a sequence gap: sequences must be contiguous 1..%d",
					pk.side, pk.source, pk.partition, expected))
			}
		}
	}
	for key := range snapshot.Frontiers {
		if _, _, _, err := ParseV1FrontierKey(key); err != nil {
			return v1Invalid("frontiers["+key+"]", err.Error())
		}
	}
	for name := range snapshot.Cursors {
		if strings.TrimSpace(name) == "" {
			return v1Invalid("cursors", "consumer cursor names must be non-empty")
		}
	}
	return nil
}

// ParseV1FrontierKey parses the legacy "side/source/partition" frontier map
// key. The legacy format joins three components with '/', so keys with extra
// slash-separated components are ambiguous and rejected.
func ParseV1FrontierKey(key string) (domain.Side, string, string, error) {
	parts := strings.Split(key, "/")
	if len(parts) != 3 {
		return "", "", "", fmt.Errorf("frontier key %q must be side/source/partition", key)
	}
	side, err := domain.ParseSide(parts[0])
	if err != nil {
		return "", "", "", err
	}
	if strings.TrimSpace(parts[1]) == "" || strings.TrimSpace(parts[2]) == "" {
		return "", "", "", fmt.Errorf("frontier key %q has empty source or partition", key)
	}
	return side, parts[1], parts[2], nil
}

// V1CanonicalDigest returns a stable SHA-256 fingerprint of the snapshot's
// canonical encoding (format defaulted, records deterministically ordered).
// It binds a migration journal to exactly one legacy snapshot.
func V1CanonicalDigest(snapshot V1Snapshot) (string, error) {
	copy := snapshot
	copy.Records = append([]V1Record(nil), snapshot.Records...)
	raw, err := EncodeV1(copy)
	if err != nil {
		return "", err
	}
	sum := sha256.Sum256(raw)
	return hex.EncodeToString(sum[:]), nil
}

// V1PlannedRecord is one validated legacy record converted into the current
// command format. Legacy snapshots carry no version field: every materialized
// record is the identity's single active version 1.
type V1PlannedRecord struct {
	Order   int            `json:"order"`
	Command domain.Command `json:"command"`
}

// V1PlannedFrontier is one legacy frontier entry. The legacy snapshot records
// only a position, so migration opens the partition at generation 1 — the
// first generation of that partition in the current store.
type V1PlannedFrontier struct {
	Key        string      `json:"key"`
	Side       domain.Side `json:"side"`
	Source     string      `json:"source"`
	Partition  string      `json:"partition"`
	Generation uint64      `json:"generation"`
	Position   int64       `json:"position"`
}

// V1Cursor is a legacy consumer cursor: the consumer's last confirmed batch
// position, whose numeric meaning is preserved in the migrated consumer.
type V1Cursor struct {
	Name     string `json:"name"`
	Position uint64 `json:"position"`
}

// V1MigrationPlan is the deterministic, validation-checked migration plan.
type V1MigrationPlan struct {
	Digest    string              `json:"digest"`
	Records   []V1PlannedRecord   `json:"records"`
	Frontiers []V1PlannedFrontier `json:"frontiers"`
	Cursors   []V1Cursor          `json:"cursors"`
}

// PlanV1Migration validates the snapshot and builds the deterministic plan
// that the runtime migration driver replays through the current machinery.
func PlanV1Migration(snapshot V1Snapshot) (V1MigrationPlan, error) {
	if err := ValidateV1(snapshot); err != nil {
		return V1MigrationPlan{}, err
	}
	digest, err := V1CanonicalDigest(snapshot)
	if err != nil {
		return V1MigrationPlan{}, err
	}
	plan := V1MigrationPlan{Digest: digest}

	records := append([]V1Record(nil), snapshot.Records...)
	sort.Slice(records, func(i, j int) bool {
		return v1RecordOrderKey(records[i]) < v1RecordOrderKey(records[j])
	})
	for i, record := range records {
		side, _ := domain.ParseSide(record.Side) // validated above
		kind := domain.Upsert
		if record.Deleted {
			kind = domain.Delete
		}
		id := domain.RecordID{Side: side, Source: record.Source, Partition: record.Partition, Sequence: record.Sequence}
		// Stable, content-bound request identity: retries of the same snapshot
		// produce the same request IDs, so the ingest gate deduplicates them.
		requestID := fmt.Sprintf("peggedstream-v1-migration:%s:%04d", digest[:16], i+1)
		command := domain.Command{
			RequestID: requestID,
			Kind:      kind,
			ID:        id,
			Key:       record.Key,
			EventTime: record.Timestamp,
			Version:   1,
			Payload:   cloneV1Payload(record.Payload),
		}
		plan.Records = append(plan.Records, V1PlannedRecord{Order: i + 1, Command: command})
	}

	keys := make([]string, 0, len(snapshot.Frontiers))
	for key := range snapshot.Frontiers {
		keys = append(keys, key)
	}
	sort.Strings(keys)
	for _, key := range keys {
		side, source, partition, err := ParseV1FrontierKey(key)
		if err != nil {
			return V1MigrationPlan{}, v1Invalid("frontiers["+key+"]", err.Error())
		}
		plan.Frontiers = append(plan.Frontiers, V1PlannedFrontier{
			Key:        key,
			Side:       side,
			Source:     source,
			Partition:  partition,
			Generation: 1,
			Position:   snapshot.Frontiers[key],
		})
	}

	names := make([]string, 0, len(snapshot.Cursors))
	for name := range snapshot.Cursors {
		names = append(names, name)
	}
	sort.Strings(names)
	for _, name := range names {
		plan.Cursors = append(plan.Cursors, V1Cursor{Name: name, Position: snapshot.Cursors[name]})
	}
	return plan, nil
}

func v1RecordOrderKey(record V1Record) string {
	side, err := domain.ParseSide(record.Side)
	if err != nil {
		side = domain.Side(strings.ToLower(strings.TrimSpace(record.Side)))
	}
	id := domain.RecordID{Side: side, Source: record.Source, Partition: record.Partition, Sequence: record.Sequence}
	return id.String()
}

func cloneV1Payload(src map[string]string) map[string]string {
	if src == nil {
		return nil
	}
	dst := make(map[string]string, len(src))
	for k, v := range src {
		dst[k] = v
	}
	return dst
}

// ErrFramedTailCorrupt is returned when a framed file contains a complete
// frame whose checksum or length is invalid. Such corruption is never
// truncated away: only an incomplete (torn) final frame from an interrupted
// append is repaired.
var ErrFramedTailCorrupt = errors.New("corrupt framed record")

// RepairFramedTail removes a torn/incomplete final frame from a checksum-framed
// file (the shared input.wal / outbox.wal framing: 8-byte big-endian length,
// 32-byte SHA-256, payload). It returns the number of bytes truncated. A
// clean file (or a missing file) yields zero. A complete but corrupt frame
// returns ErrFramedTailCorrupt without modifying the file.
func RepairFramedTail(path string) (int64, error) {
	file, err := os.OpenFile(path, os.O_RDWR, 0o600)
	if errors.Is(err, os.ErrNotExist) {
		return 0, nil
	}
	if err != nil {
		return 0, err
	}
	defer file.Close()

	var offset int64
	for {
		frameStart := offset
		header := make([]byte, 8)
		n, err := io.ReadFull(file, header)
		offset += int64(n)
		if errors.Is(err, io.EOF) {
			return 0, nil // clean end of file at a frame boundary
		}
		if errors.Is(err, io.ErrUnexpectedEOF) {
			return truncateFrame(file, frameStart, "partial frame header")
		}
		if err != nil {
			return 0, err
		}
		length := int64(binary.BigEndian.Uint64(header))
		if length > maxFrameBytes {
			return 0, fmt.Errorf("%w: %s frame at offset %d declares length %d", ErrFramedTailCorrupt, path, frameStart, length)
		}
		checksum := make([]byte, sha256.Size)
		n, err = io.ReadFull(file, checksum)
		offset += int64(n)
		if errors.Is(err, io.EOF) || errors.Is(err, io.ErrUnexpectedEOF) {
			return truncateFrame(file, frameStart, "torn frame checksum")
		}
		if err != nil {
			return 0, err
		}
		payload := make([]byte, length)
		n, err = io.ReadFull(file, payload)
		offset += int64(n)
		if errors.Is(err, io.EOF) || errors.Is(err, io.ErrUnexpectedEOF) {
			return truncateFrame(file, frameStart, "torn frame payload")
		}
		if err != nil {
			return 0, err
		}
		actual := sha256.Sum256(payload)
		if string(actual[:]) != string(checksum) {
			return 0, fmt.Errorf("%w: %s frame at offset %d checksum mismatch", ErrFramedTailCorrupt, path, frameStart)
		}
	}
}

func truncateFrame(file *os.File, frameStart int64, reason string) (int64, error) {
	info, err := file.Stat()
	if err != nil {
		return 0, err
	}
	removed := info.Size() - frameStart
	if err := file.Truncate(frameStart); err != nil {
		return 0, err
	}
	if err := file.Sync(); err != nil {
		return 0, err
	}
	_ = reason
	return removed, nil
}
