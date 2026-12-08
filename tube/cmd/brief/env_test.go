package main

import (
	"fmt"
	"os"
	"testing"
)

// TestMain points the XDG data directory (brief serve's default Brief
// data), the server data directory and the Tube config directory at
// directories of its own, so that no
// test writes into the user's.
func TestMain(m *testing.M) {
	dir, err := os.MkdirTemp("", "brief-cmd-test-")
	if err != nil {
		fmt.Fprintln(os.Stderr, err)
		os.Exit(1)
	}
	os.Setenv("RPC25519_SERVER_DATA_DIR", dir)
	os.Setenv("XDG_CONFIG_HOME", dir)
	os.Setenv("XDG_DATA_HOME", dir)
	code := m.Run()
	os.RemoveAll(dir)
	os.Exit(code)
}
