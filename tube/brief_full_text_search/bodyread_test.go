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
		{"sized", func(t *testing.T, body []byte) []byte {
			r := httptest.NewRequest("POST", "/x/_bulk", bytes.NewReader(body))
			b, err := readAllSized(r.Body, r.ContentLength, MaxHTTPBody)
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
