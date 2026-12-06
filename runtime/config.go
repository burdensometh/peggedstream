package runtime

import (
	"errors"
	"path/filepath"
	"time"

	"peggedstream/domain"
)

type Config struct {
	DataDir  string        `json:"data_dir"`
	Contract string        `json:"contract"`
	Window   domain.Window `json:"window"`
	// Grace is the post-seal grace allowance in clock nanoseconds. A late
	// matching peer arriving at or before seal-time + Grace revokes the
	// published unmatched and produces the real match in the same batch;
	// a later arrival keeps the seal and is recorded as a rejection.
	Grace int64 `json:"grace,omitempty"`
	// GraceNanos, GracePeriod, GraceWindow, and LateGrace are accepted
	// synonyms for the same nanosecond allowance.
	GraceNanos  int64 `json:"grace_nanos,omitempty"`
	GracePeriod int64 `json:"grace_period,omitempty"`
	GraceWindow int64 `json:"grace_window,omitempty"`
	LateGrace   int64 `json:"late_grace,omitempty"`
	// GraceDuration expresses the same allowance as a Go duration.
	GraceDuration time.Duration `json:"grace_duration,omitempty"`
}

// EffectiveGraceNanos resolves the effective grace allowance in clock
// nanoseconds from the explicit Config fields, falling back to the window's
// own grace.
func (c Config) EffectiveGraceNanos() int64 {
	for _, value := range []int64{c.Grace, c.GraceNanos, c.GracePeriod, c.GraceWindow, c.LateGrace} {
		if value > 0 {
			return value
		}
	}
	if c.GraceDuration > 0 {
		return int64(c.GraceDuration)
	}
	return c.Window.GraceNanos()
}

func (c Config) Validate() error {
	if c.DataDir == "" || !filepath.IsAbs(c.DataDir) {
		return errors.New("data_dir must be absolute")
	}
	if c.Contract == "" {
		return errors.New("join contract is required")
	}
	if err := c.Window.Validate(); err != nil {
		return err
	}
	for _, value := range []int64{c.Grace, c.GraceNanos, c.GracePeriod, c.GraceWindow, c.LateGrace} {
		if value < 0 {
			return errors.New("grace period must be non-negative")
		}
	}
	if c.GraceDuration < 0 {
		return errors.New("grace period must be non-negative")
	}
	return nil
}
