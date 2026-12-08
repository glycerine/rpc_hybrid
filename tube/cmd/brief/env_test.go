package main

import (
	"fmt"
	"os"
	"testing"
)

// TestMain points the server data directory (brief serve's default data)
// at a directory of its own, so that no test writes into the user's.
func TestMain(m *testing.M) {
	dir, err := os.MkdirTemp("", "brief-cmd-test-")
	if err != nil {
		fmt.Fprintln(os.Stderr, err)
		os.Exit(1)
	}
	os.Setenv("RPC25519_SERVER_DATA_DIR", dir)
	code := m.Run()
	os.RemoveAll(dir)
	os.Exit(code)
}
