package brief

import (
	"reflect"
	"strings"
	"testing"
)

// decodeSource decodes a stored _source as decodeJSONNumber does
// (numbers as json.Number, duplicate names the last's, invalid UTF-8
// replaced), reading the bytes as they are: a 64 KB source allocates
// little more than its strings, not a buffered copy of the input too.
func TestDecodeSourceMatchesDecodeJSONNumber(t *testing.T) {
	big := strings.Repeat("word ", 13000)
	srcs := []string{
		`{}`,
		`{"a":1,"b":-2.5e10,"c":123456789012345678901234567890,"d":0.1,"e":1E-7}`,
		`{"s":"xé😀\n\"q\"","t":true,"f":false,"n":null}`,
		`{"arr":[1,"two",[3,{"four":4}],{"five":[5.0]}],"obj":{"x":{"y":{"z":"deep"}}}}`,
		`{"dup":1,"dup":2}`,
		"{\"bad\":\"\xff\xfe ok\"}",
		` {"spaced" : [ 1 , 2 ] } `,
		`{"body":"` + big + `","n":7}`,
	}
	for _, s := range srcs {
		var want map[string]any
		if err := decodeJSONNumber([]byte(s), &want); err != nil {
			t.Fatalf("%.60q: %v", s, err)
		}
		got, err := decodeSource([]byte(s))
		if err != nil {
			t.Fatalf("%.60q: %v", s, err)
		}
		if !reflect.DeepEqual(got, want) {
			t.Fatalf("%.60q: %#v, want %#v", s, got, want)
		}
	}
	src := []byte(`{"body":"` + big + `","n":7}`)
	allocs := testing.AllocsPerRun(20, func() { decodeSource(src) })
	var bytes uint64
	res := testing.Benchmark(func(b *testing.B) {
		b.ReportAllocs()
		for i := 0; i < b.N; i++ {
			decodeSource(src)
		}
	})
	bytes = uint64(res.AllocedBytesPerOp())
	t.Logf("%d-byte source: %.0f allocations, %d bytes", len(src), allocs, bytes)
	if bytes > uint64(len(src))*3/2 {
		t.Fatalf("decoding a %d-byte source allocates %d bytes, want at most 1.5x", len(src), bytes)
	}
}
