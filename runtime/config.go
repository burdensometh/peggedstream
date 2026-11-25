package runtime

import (
	"errors"
	"path/filepath"

	"peggedstream/domain"
)

type Config struct {
	DataDir  string        `json:"data_dir"`
	Contract string        `json:"contract"`
	Window   domain.Window `json:"window"`
}

func (c Config) Validate() error {
	if c.DataDir == "" || !filepath.IsAbs(c.DataDir) {
		return errors.New("data_dir must be absolute")
	}
	if c.Contract == "" {
		return errors.New("join contract is required")
	}
	return c.Window.Validate()
}
