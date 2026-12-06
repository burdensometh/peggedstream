package domain

import (
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"strings"
)

// PairCommand is an atomic two-sided input transaction. The outer
// RequestID is the single transaction identity: it is permanently bound
// to the digest of the whole pair content. The embedded commands are the
// two facts, one from each independent (left/right) partition; their own
// request ids are not transaction identities and are excluded from the
// pair digest so retries carrying cosmetic inner ids still compare equal.
type PairCommand struct {
	RequestID string  `json:"request_id"`
	Left      Command `json:"left"`
	Right     Command `json:"right"`
}

// Validate checks the pair envelope and both embedded facts without any
// state. The two sides must target the left and right partitions
// respectively; the gate independently enforces per-partition sequence and
// per-record version rules.
func (p PairCommand) Validate() error {
	if strings.TrimSpace(p.RequestID) == "" {
		return errors.New("pair request_id is required")
	}
	if err := p.Left.validateRecord(); err != nil {
		return fmt.Errorf("left command invalid: %w", err)
	}
	if err := p.Right.validateRecord(); err != nil {
		return fmt.Errorf("right command invalid: %w", err)
	}
	if p.Left.ID.Side != Left {
		return errors.New("pair left command must target the left side")
	}
	if p.Right.ID.Side != Right {
		return errors.New("pair right command must target the right side")
	}
	return nil
}

// Digest returns the stable content digest bound to the pair request id.
// The outer and inner request ids are blanked before hashing so the digest
// covers exactly the two record facts (kind, identity, key, time, version,
// payload).
func (p PairCommand) Digest() string {
	copy := p
	copy.RequestID = ""
	copy.Left.RequestID = ""
	copy.Right.RequestID = ""
	raw, _ := json.Marshal(copy)
	sum := sha256.Sum256(raw)
	return hex.EncodeToString(sum[:])
}
