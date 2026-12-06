package domain

import (
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"strings"
)

type Side string

const (
	Left  Side = "left"
	Right Side = "right"
)

func ParseSide(raw string) (Side, error) {
	switch Side(strings.ToLower(strings.TrimSpace(raw))) {
	case Left:
		return Left, nil
	case Right:
		return Right, nil
	default:
		return "", fmt.Errorf("unknown side %q", raw)
	}
}

func (s Side) Opposite() Side {
	if s == Left {
		return Right
	}
	return Left
}

func (s Side) Valid() bool { return s == Left || s == Right }

// JoinMode selects how an input record is matched against the opposite side.
//
// JoinModeWindowed is the original interval semantics: every opposite-side
// record inside the window is matched. JoinModeAsOf chooses a single right
// version per left record: the nearest right version whose event time is not
// later than the left record.
type JoinMode string

const (
	JoinModeWindowed JoinMode = "windowed"
	JoinModeAsOf     JoinMode = "as-of"
)

func ParseJoinMode(raw string) (JoinMode, error) {
	switch JoinMode(strings.ToLower(strings.TrimSpace(raw))) {
	case "", JoinModeWindowed:
		return JoinModeWindowed, nil
	case JoinModeAsOf, "asof", "as_of":
		return JoinModeAsOf, nil
	default:
		return "", fmt.Errorf("unknown join mode %q", raw)
	}
}

func (m JoinMode) Valid() bool { return m == JoinModeWindowed || m == JoinModeAsOf }

type RecordID struct {
	Side      Side   `json:"side"`
	Source    string `json:"source"`
	Partition string `json:"partition"`
	Sequence  uint64 `json:"sequence"`
}

func (id RecordID) Validate() error {
	if !id.Side.Valid() {
		return errors.New("record side must be left or right")
	}
	if strings.TrimSpace(id.Source) == "" || strings.TrimSpace(id.Partition) == "" {
		return errors.New("record source and partition are required")
	}
	if id.Sequence == 0 {
		return errors.New("record sequence starts at one")
	}
	return nil
}

func (id RecordID) String() string {
	return fmt.Sprintf("%s/%s/%s/%020d", id.Side, id.Source, id.Partition, id.Sequence)
}

type CommandKind string

const (
	Upsert CommandKind = "upsert"
	Delete CommandKind = "delete"
)

type Command struct {
	RequestID string            `json:"request_id"`
	Kind      CommandKind       `json:"kind"`
	ID        RecordID          `json:"id"`
	Key       string            `json:"key"`
	EventTime int64             `json:"event_time"`
	Version   uint64            `json:"version"`
	Payload   map[string]string `json:"payload,omitempty"`
}

func (c Command) Validate() error {
	if strings.TrimSpace(c.RequestID) == "" {
		return errors.New("request_id is required")
	}
	if c.Kind != Upsert && c.Kind != Delete {
		return fmt.Errorf("unsupported command kind %q", c.Kind)
	}
	if err := c.ID.Validate(); err != nil {
		return err
	}
	if strings.TrimSpace(c.Key) == "" {
		return errors.New("join key is required")
	}
	if c.Version == 0 {
		return errors.New("record version starts at one")
	}
	if c.Kind == Delete && len(c.Payload) != 0 {
		return errors.New("delete command cannot carry payload")
	}
	return nil
}

func (c Command) Digest() string {
	copy := c
	copy.RequestID = ""
	raw, _ := json.Marshal(copy)
	sum := sha256.Sum256(raw)
	return hex.EncodeToString(sum[:])
}

type Record struct {
	ID        RecordID          `json:"id"`
	Key       string            `json:"key"`
	EventTime int64             `json:"event_time"`
	Version   uint64            `json:"version"`
	Payload   map[string]string `json:"payload,omitempty"`
	Deleted   bool              `json:"deleted"`
}

func RecordFromCommand(c Command) Record {
	return Record{ID: c.ID, Key: c.Key, EventTime: c.EventTime, Version: c.Version, Payload: cloneMap(c.Payload), Deleted: c.Kind == Delete}
}

func cloneMap(src map[string]string) map[string]string {
	if src == nil {
		return nil
	}
	dst := make(map[string]string, len(src))
	for k, v := range src {
		dst[k] = v
	}
	return dst
}

type RecordRef struct {
	ID      RecordID `json:"id"`
	Version uint64   `json:"version"`
}

func Ref(r Record) RecordRef { return RecordRef{ID: r.ID, Version: r.Version} }

func (r RecordRef) String() string { return fmt.Sprintf("%s@%d", r.ID.String(), r.Version) }

type Window struct {
	Before         int64 `json:"before"`
	After          int64 `json:"after"`
	LowerInclusive bool  `json:"lower_inclusive"`
	UpperInclusive bool  `json:"upper_inclusive"`
}

func (w Window) Validate() error {
	if w.Before < 0 || w.After < 0 {
		return errors.New("window bounds must be non-negative")
	}
	return nil
}

func (w Window) Contains(leftTime, rightTime int64) bool {
	delta := rightTime - leftTime
	lowerOK := delta > -w.Before || (w.LowerInclusive && delta == -w.Before)
	upperOK := delta < w.After || (w.UpperInclusive && delta == w.After)
	return lowerOK && upperOK
}

func (w Window) OppositeRange(anchor int64, side Side) (int64, int64, bool, bool) {
	if side == Left {
		return anchor - w.Before, anchor + w.After, w.LowerInclusive, w.UpperInclusive
	}
	return anchor - w.After, anchor + w.Before, w.UpperInclusive, w.LowerInclusive
}

type OutputKind string

const (
	MatchOutput     OutputKind = "match"
	UnmatchedOutput OutputKind = "unmatched"
	RetractOutput   OutputKind = "retract"
)

type Output struct {
	ID        string     `json:"id"`
	Kind      OutputKind `json:"kind"`
	Left      *RecordRef `json:"left,omitempty"`
	Right     *RecordRef `json:"right,omitempty"`
	Retracts  string     `json:"retracts,omitempty"`
	Cause     string     `json:"cause"`
	CreatedAt int64      `json:"created_at"`
}

func StableOutputID(kind OutputKind, left, right *RecordRef, contract string) string {
	parts := []string{string(kind), contract, "-", "-"}
	if left != nil {
		parts[2] = left.String()
	}
	if right != nil {
		parts[3] = right.String()
	}
	sum := sha256.Sum256([]byte(strings.Join(parts, "\x00")))
	return hex.EncodeToString(sum[:16])
}

type EvidenceEdge struct {
	From string `json:"from"`
	To   string `json:"to"`
	Kind string `json:"kind"`
}

type Snapshot struct {
	Version   int             `json:"version"`
	WALOffset int64           `json:"wal_offset"`
	CreatedAt int64           `json:"created_at"`
	Sections  json.RawMessage `json:"sections"`
}
