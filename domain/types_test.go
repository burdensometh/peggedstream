package domain

import "testing"

func TestWindowEndpointContracts(t *testing.T) {
	inclusive := Window{Before: 10, After: 20, LowerInclusive: true, UpperInclusive: true}
	if !inclusive.Contains(100, 90) || !inclusive.Contains(100, 120) {
		t.Fatal("inclusive endpoints rejected")
	}
	exclusive := Window{Before: 10, After: 20, LowerInclusive: false, UpperInclusive: false}
	if exclusive.Contains(100, 90) || exclusive.Contains(100, 120) {
		t.Fatal("exclusive endpoints accepted")
	}
	if !exclusive.Contains(100, 91) || !exclusive.Contains(100, 119) {
		t.Fatal("interior rejected")
	}
}

func TestParseJoinModeDefaultsAndAliases(t *testing.T) {
	for _, raw := range []string{"", "windowed", "WINDOWED"} {
		mode, err := ParseJoinMode(raw)
		if err != nil || mode != JoinModeWindowed {
			t.Fatalf("raw %q -> %q err=%v", raw, mode, err)
		}
	}
	for _, raw := range []string{"as-of", "asof", "as_of", "AS-OF"} {
		mode, err := ParseJoinMode(raw)
		if err != nil || mode != JoinModeAsOf {
			t.Fatalf("raw %q -> %q err=%v", raw, mode, err)
		}
	}
	if _, err := ParseJoinMode("nearest"); err == nil {
		t.Fatal("unknown mode accepted")
	}
}

func TestStableOutputIdentityIncludesVersions(t *testing.T) {
	id := RecordID{Side: Left, Source: "l", Partition: "p", Sequence: 1}
	right := RecordRef{ID: RecordID{Side: Right, Source: "r", Partition: "p", Sequence: 1}, Version: 1}
	leftV1 := RecordRef{ID: id, Version: 1}
	leftV2 := RecordRef{ID: id, Version: 2}
	first := StableOutputID(MatchOutput, &leftV1, &right, "c")
	if first != StableOutputID(MatchOutput, &leftV1, &right, "c") {
		t.Fatal("identity is not deterministic")
	}
	if first == StableOutputID(MatchOutput, &leftV2, &right, "c") {
		t.Fatal("version absent from identity")
	}
}
