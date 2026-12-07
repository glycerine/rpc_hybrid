//go:build synctest

package brief

import (
	"reflect"
	"testing"
	"testing/synctest"
	"unsafe"

	"github.com/blevesearch/bleve/v2"
	index "github.com/blevesearch/bleve_index_api"
)

// bubbleOrNot runs f in a synctest bubble under "go test -tags synctest".
// Tests that start a Tube cluster need it: tube.SetupTestCluster then
// uses rpc_hybrid's simulated network, whose scheduler must run in a
// bubble (as in tube's own synctest.go).
const faketime = true

func bubbleOrNot(t *testing.T, f func(t *testing.T)) {
	synctest.Test(t, func(t *testing.T) {
		defer bubbleBleveAnalysis()()
		f(t)
	})
}

// bubbleBleveAnalysis gives bleve an analysis queue whose workers run in
// the current bubble, and returns the undo. bleve indexes through one
// process-wide queue (bleve.Config's unexported analysisQueue) started at
// init, outside any bubble; a bubbled batch handing its channel to those
// workers is a fatal "send on synctest channel from outside bubble". The
// queue is swapped by reflection; the undo stops the bubble's workers and
// puts the original queue back untouched.
func bubbleBleveAnalysis() (undo func()) {
	f := reflect.ValueOf(bleve.Config).Elem().FieldByName("analysisQueue")
	p := (**index.AnalysisQueue)(unsafe.Pointer(f.UnsafeAddr()))
	orig, q := *p, index.NewAnalysisQueue(4)
	*p = q
	return func() {
		*p = orig
		q.Close()
	}
}
