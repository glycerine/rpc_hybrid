package tube

import (
	"fmt"
	"os"
	"testing"
)

// TestMain points the server data directory (GetServerDataDir, which
// prefers ZDB_PAXOS_DATA_DIR) at a directory of its own for the run, so
// that no test, given no DataDir, writes into the user's Tube data
// (~/.local/state/tube), a product directory, not a test one.
func TestMain(m *testing.M) {
	dir, err := os.MkdirTemp("", "tube-test-data-")
	if err != nil {
		fmt.Fprintln(os.Stderr, err)
		os.Exit(1)
	}
	os.Setenv("ZDB_PAXOS_DATA_DIR", dir)
	code := m.Run()
	os.RemoveAll(dir)
	os.Exit(code)
}
