package brief

import "testing"

// TestOS_FilterPathKeepsNull: filter_path keeps a selected field whose
// value is null, as OpenSearch 3.10.1 does:
//
//	filter_path=hits.hits._source.x -> {"hits":{"hits":[{"_source":{"x":null}}]}}
func TestOS_FilterPathKeepsNull(t *testing.T) {
	e := newOS(t)
	e.must(201, "PUT", "/fpn/_doc/1?refresh=true", `{"x":null,"y":1}`)
	for path, want := range map[string]string{
		"hits.hits._source.x":            `{"hits":{"hits":[{"_source":{"x":null}}]}}`,
		"hits.hits._source":              `{"hits":{"hits":[{"_source":{"x":null,"y":1}}]}}`,
		"hits.hits._source.x,hits.total": `{"hits":{"hits":[{"_source":{"x":null}}],"total":{"relation":"eq","value":1}}}`,
	} {
		r := e.do("GET", "/fpn/_search?filter_path="+path, "")
		if got := rawJSON(r.body); got != want {
			t.Errorf("%s: %s, want %s", path, got, want)
		}
	}
}
