package brief

import (
	"bytes"
	"fmt"
	"net/http/httptest"
	"strings"
	"testing"
)

// bulkBody is an NDJSON _bulk body of n documents of about size bytes.
func bulkBody(n, size int) []byte {
	var b bytes.Buffer
	for i := 0; i < n; i++ {
		fmt.Fprintf(&b, "{\"index\":{\"_id\":\"%d\"}}\n{\"body\":\"%s\"}\n", i, strings.Repeat("w", size))
	}
	return b.Bytes()
}

// A request body of known length is read into one buffer of that
// length, not grown by doubling: about 1x its size, on either API.
func TestBodyRead_OneBufferOfContentLength(t *testing.T) {
	body := bulkBody(64, 512<<10) // 32 MB
	for _, c := range []struct {
		name string
		read func(*testing.T, []byte) []byte
	}{
		{"native", func(t *testing.T, body []byte) []byte {
			b, err := readBody(httptest.NewRequest("POST", "/_brief/x/_bulk", bytes.NewReader(body)))
			if err != nil {
				t.Fatal(err)
			}
			return b
		}},
		{"es", func(t *testing.T, body []byte) []byte {
			b, err := readESBody(httptest.NewRequest("POST", "/x/_bulk", bytes.NewReader(body)), MaxHTTPBody)
			if err != nil {
				t.Fatal(err)
			}
			return b
		}},
	} {
		var got []byte
		a := allocOf(func() { got = c.read(t, body) })
		if !bytes.Equal(got, body) {
			t.Fatalf("%s: body read differs", c.name)
		}
		if a > uint64(len(body))*11/10 {
			t.Fatalf("%s: reading a %d byte body allocated %d bytes (%.1fx)", c.name, len(body), a, float64(a)/float64(len(body)))
		}
	}
}

// The native _bulk's documents are slices of the body it read, not
// copies of each line.
func TestParseBulk_DocumentsAreNotCopied(t *testing.T) {
	body := bulkBody(64, 512<<10)
	var items []*bulkItem
	var err error
	a := allocOf(func() { items, err = parseBulkBytes(body, "x") })
	if err != nil || len(items) != 64 {
		t.Fatalf("parse: %d items, %v", len(items), err)
	}
	if a > uint64(len(body))/10 {
		t.Fatalf("parsing a %d byte body allocated %d bytes (%.2fx): documents copied", len(body), a, float64(a)/float64(len(body)))
	}
	if !strings.HasPrefix(string(items[3].req.Source), `{"body":"www`) || items[3].req.ID != "3" {
		t.Fatalf("item 3: %q %s", items[3].req.ID, items[3].req.Source[:20])
	}
}
