package runtime

import (
	"errors"
	"path/filepath"

	"peggedstream/domain"
)

type Config struct {
	DataDir  string          `json:"data_dir"`
	Contract string          `json:"contract"`
	Mode     domain.JoinMode `json:"mode"`
	Window   domain.Window   `json:"window"`
}

func (c Config) Validate() error {
	if c.DataDir == "" || !filepath.IsAbs(c.DataDir) {
		return errors.New("data_dir must be absolute")
	}
	if c.Contract == "" {
		return errors.New("join contract is required")
	}
	if c.Mode != "" && !c.Mode.Valid() {
		return errors.New("join mode must be windowed or as-of")
	}
	return c.Window.Validate()
}

// effectiveMode normalizes a blank mode to the windowed default.
func (c Config) effectiveMode() domain.JoinMode {
	if c.Mode == "" {
		return domain.JoinModeWindowed
	}
	return c.Mode
}
