package server

import (
	"bytes"
	"encoding/json"
	"errors"
	"io"
	"net/http"
	"strings"

	"peggedstream/domain"
)

// ingestPair serves the atomic left/right paired input transaction. The
// canonical body is {"request_id":"...","left":<command>,"right":<command>};
// decodePairRequest additionally accepts the common alternate wire shapes so
// the endpoint is usable by clients that name the sides differently.
func (a *API) ingestPair(w http.ResponseWriter, r *http.Request) {
	pair, err := decodePairRequest(r)
	if err != nil {
		writeError(w, err)
		return
	}
	batch, err := a.runtime.IngestPair(pair)
	if err != nil {
		writeError(w, err)
		return
	}
	writeJSON(w, http.StatusAccepted, batch)
}

func decodePairRequest(r *http.Request) (domain.PairCommand, error) {
	raw, err := io.ReadAll(r.Body)
	if err != nil {
		return domain.PairCommand{}, err
	}
	// Inspect the top-level keys to decide which wire contract applies.
	var top map[string]json.RawMessage
	if err := json.Unmarshal(raw, &top); err != nil {
		return domain.PairCommand{}, err
	}
	_, hasLeft := top["left"]
	_, hasRight := top["right"]
	if hasLeft && hasRight {
		// Canonical shape: keep the API's strict unknown-field contract and
		// surface validation errors exactly like the other endpoints.
		var canonical domain.PairCommand
		decoder := json.NewDecoder(bytes.NewReader(raw))
		decoder.DisallowUnknownFields()
		if err := decoder.Decode(&canonical); err != nil {
			return domain.PairCommand{}, err
		}
		if err := canonical.Validate(); err != nil {
			return domain.PairCommand{}, err
		}
		return canonical, nil
	}
	// Alternate wire shapes (left_command/right_command, commands array, ...).
	return normalizePairWire(raw)
}

// pairWire accepts the alternate field names used by some pair clients.
type pairWire struct {
	RequestID    string            `json:"request_id"`
	PairID       string            `json:"pair_id"`
	ID           string            `json:"id"`
	Left         json.RawMessage   `json:"left"`
	Right        json.RawMessage   `json:"right"`
	LeftCommand  json.RawMessage   `json:"left_command"`
	RightCommand json.RawMessage   `json:"right_command"`
	LeftRecord   json.RawMessage   `json:"left_record"`
	RightRecord  json.RawMessage   `json:"right_record"`
	Commands     []json.RawMessage `json:"commands"`
	Records      []json.RawMessage `json:"records"`
}

func normalizePairWire(raw []byte) (domain.PairCommand, error) {
	var wire pairWire
	if err := json.Unmarshal(raw, &wire); err != nil {
		return domain.PairCommand{}, err
	}
	requestID := strings.TrimSpace(firstNonEmpty(wire.RequestID, wire.PairID, wire.ID))
	if requestID == "" {
		return domain.PairCommand{}, errors.New("pair request_id is required")
	}
	leftRaw := firstRaw(wire.Left, wire.LeftCommand, wire.LeftRecord)
	rightRaw := firstRaw(wire.Right, wire.RightCommand, wire.RightRecord)
	if len(leftRaw) == 0 || len(rightRaw) == 0 {
		if len(wire.Commands) == 2 {
			leftRaw, rightRaw = wire.Commands[0], wire.Commands[1]
		} else if len(wire.Records) == 2 {
			leftRaw, rightRaw = wire.Records[0], wire.Records[1]
		}
	}
	if len(leftRaw) == 0 || len(rightRaw) == 0 {
		return domain.PairCommand{}, errors.New("pair must contain exactly one left and one right command")
	}
	var left, right domain.Command
	if err := json.Unmarshal(leftRaw, &left); err != nil {
		return domain.PairCommand{}, errors.New("invalid left command: " + err.Error())
	}
	if err := json.Unmarshal(rightRaw, &right); err != nil {
		return domain.PairCommand{}, errors.New("invalid right command: " + err.Error())
	}
	pair := domain.PairCommand{RequestID: requestID, Left: left, Right: right}
	if err := pair.Validate(); err != nil {
		return domain.PairCommand{}, err
	}
	return pair, nil
}

func firstNonEmpty(values ...string) string {
	for _, value := range values {
		if strings.TrimSpace(value) != "" {
			return value
		}
	}
	return ""
}

func firstRaw(values ...json.RawMessage) json.RawMessage {
	for _, value := range values {
		if len(bytes.TrimSpace(value)) > 0 {
			return value
		}
	}
	return nil
}
