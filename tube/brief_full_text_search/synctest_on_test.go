//go:build synctest

package brief

import (
	"testing"
	"testing/synctest"
)

// bubbleOrNot runs f in a synctest bubble under "go test -tags synctest".
// Tests that start a Tube cluster need it: tube.SetupTestCluster then
// uses rpc_hybrid's simulated network, whose scheduler must run in a
// bubble (as in tube's own synctest.go).
const faketime = true

func bubbleOrNot(t *testing.T, f func(t *testing.T)) {
	synctest.Test(t, f)
}
