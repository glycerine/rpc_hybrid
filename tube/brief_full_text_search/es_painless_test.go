package brief

// File naming: es_*.go files hold the REST core that the OpenSearch and
// Elasticsearch dialects share (named for the API both inherited, not
// for Elasticsearch alone); os_*.go files hold what only OpenSearch has.
// See the header of es_http.go.

import (
	"encoding/json"
	"testing"
)

// The interpreted Painless subset: what parses, and what each script
// yields for one document.
func TestPainless_Subset(t *testing.T) {
	var src map[string]any
	json.Unmarshal([]byte(`{"a":{"b":[1,2,3],"s":"Hi","n":null,"t":"2026-12-01T10:00:00.000Z"},"k":"v"}`), &src)
	d := &esDoc{index: "i", rec: &DocRec{ID: "1"}, src: src}
	env := &esEnv{fields: esFieldTable(map[string]any{"properties": map[string]any{"k": map[string]any{"type": "keyword"}}})}
	for _, c := range []struct {
		src  string
		want string // JSON of the values; "" means it must not parse
	}{
		{"emit(42)", "[42]"},
		{"def a = params._source['a']; if (a != null) emit((long) a['b'].size());", "[3]"},
		{"def a = params._source.a; for (x in a.b) { emit(x); }", "[1,2,3]"},
		{"for (def x : params._source['a']['b']) { if (x >= 2) emit(x); }", "[2,3]"},
		{"emit(params._source['a']['s'].toLowerCase())", `["hi"]`},
		{"def v = params._source['a']['t']; emit(Instant.parse(v).toEpochMilli());", "[1796119200000]"},
		{"emit(doc['k'].size() > 0 ? doc['k'].value : 'none')", `["v"]`},
		{"emit(doc.containsKey('k') && !doc.containsKey('zz'))", "[true]"},
		{"emit(params._source['a']['b'].size() * 2 + 1)", "[7]"},           // arithmetic
		{"return params.p ^ 2;", ""},                                       // xor is outside the subset
		{"emit(Math.random())", ""},                                        // unknown class
		{"if (params._source instanceof Map) emit(1);", ""},                // instanceof
		{"emit(params._source['a']['n'].size())", "null"},                  // null dereference: no value
		{"long x = params._source['a']['n']; emit(x);", "null"},            // null to long: no value
		{"if (params._source['k'] == 'v') { return 7; } return 8;", "[7]"}, // return value
	} {
		body, err := compilePainless(normalizePainless(c.src))
		if c.want == "" {
			if err == nil {
				t.Fatalf("%q parsed; it is outside the subset", c.src)
			}
			continue
		}
		if err != nil {
			t.Fatalf("%q: %v", c.src, err)
		}
		got := js(painlessDocScript(body, map[string]any{"p": 1.0})(env, d))
		if got != c.want {
			t.Fatalf("%q: got %s, want %s", c.src, got, c.want)
		}
	}
}
