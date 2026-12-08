package brief

import (
	"bytes"
	"compress/gzip"
	"io"
	"os"
	"strings"
	"testing"
)

// GET /_plugins/_ppl/_grammar answers OpenSearch 3.10.1's PPL grammar
// bundle (the serialized ANTLR lexer and parser that OSD's PPL
// autocomplete runs) byte for byte; other methods are a 405 naming GET.
func TestOS_PPLGrammar(t *testing.T) {
	f, err := os.Open("os_ppl_grammar.json.gz")
	if err != nil {
		t.Fatal(err)
	}
	defer f.Close()
	zr, err := gzip.NewReader(f)
	if err != nil {
		t.Fatal(err)
	}
	want, _ := io.ReadAll(zr)
	e := newOS(t)
	r := e.do("GET", "/_plugins/_ppl/_grammar", "")
	if r.status != 200 || !bytes.Equal(bytes.TrimSpace(r.raw), bytes.TrimSpace(want)) {
		t.Fatalf("grammar: %d, %d bytes, want %d", r.status, len(r.raw), len(want))
	}
	if !strings.Contains(string(r.raw), `"grammarHash":"sha256:8a7606a88154b7f1553d141a4021a72d1d971eff4a59968c70fadf8cb864ee0c"`) {
		t.Fatalf("grammar hash: %.200s", r.raw)
	}
	r = e.do("POST", "/_plugins/_ppl/_grammar", "")
	if r.status != 405 || !strings.Contains(string(r.raw), "allowed: [GET]") {
		t.Fatalf("POST: %d %s", r.status, r.raw)
	}
}
