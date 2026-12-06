package temporal

import "math/rand"

// newRand returns a deterministic PRNG so workloads replay byte-for-byte
// across runs and checkpoints (no wall-clock seeding).
func newRand(seed int64) *rand.Rand {
	return rand.New(rand.NewSource(seed))
}
