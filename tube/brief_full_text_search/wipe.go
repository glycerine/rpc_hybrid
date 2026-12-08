package brief

import (
	"context"
	"errors"
)

// WipeOptions configures Wipe.
type WipeOptions struct {
	// Host is this host's name: recorded data directories on it are to be
	// removed here; the others are reported.
	Host string
	// Force wipes even while a recorded node still answers.
	Force bool
}

// WipeReport says what Wipe did and what is left to the caller.
type WipeReport struct {
	Tables    []string // control-plane tables dropped
	LocalDirs []string // data directories recorded on this host
	Elsewhere []string // "host:dir" of data directories on other hosts
}

// TableDropper is a control plane that can drop every table it holds.
type TableDropper interface {
	DropTables(ctx context.Context) ([]string, error)
}

// Wipe is not written yet.
func Wipe(ctx context.Context, cp ControlPlane, o WipeOptions) (*WipeReport, error) {
	return nil, errors.New("brief: wipe is not written yet")
}
