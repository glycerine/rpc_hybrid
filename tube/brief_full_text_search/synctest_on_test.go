//go:build synctest

package brief

import (
	"reflect"
	"testing"
	"testing/synctest"
	"unsafe"

	"github.com/glycerine/bleve/v2"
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

// The process has one zstd decoder for the sources of every shard. Under
// this tag some tests run in a bubble and some do not (the DST tests,
// one after another). A decoder made at its first use inside a bubble
// keeps that bubble's channels, and the next source decoded outside it
// is a fatal "receive on synctest channel from outside bubble": the
// test binary dies. So the decoder must be of no bubble.
func TestSynctest_ZstdDecoderInAndOutOfABubble(t *testing.T) {
	c, err := parseSourceCodec("")
	if err != nil {
		t.Fatal(err)
	}
	defer c.close()
	src := []byte(`{"v":1}`)
	enc, vtyp := c.compress(src, nil)
	if vtyp != vtypZstd {
		t.Fatalf("premise: the default codec is zstd; got value type %d", vtyp)
	}
	decode := func(t *testing.T) {
		got, err := decompressSource(enc, vtyp)
		if err != nil || string(got) != string(src) {
			t.Fatalf("decoded %q, %v", got, err)
		}
	}
	synctest.Test(t, decode)
	decode(t)
	synctest.Test(t, decode)
}
