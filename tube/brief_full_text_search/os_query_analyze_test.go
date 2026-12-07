package brief

import (
	"reflect"
	"testing"
)

// TestOS_QueryAnalyze pins analyze to the standard tokenizer's output
// (POST /_analyze {"analyzer":"standard"} on OpenSearch 3.10.1 and
// Elasticsearch 9.5.0 agree).
func TestOS_QueryAnalyze(t *testing.T) {
	for in, want := range map[string][]string{
		"GET /index.php 200":             {"get", "index.php", "200"},
		"host:web1 a:b":                  {"host:web1", "a:b"},
		"1.5 1,000 3;4 a,b":              {"1.5", "1,000", "3;4", "a", "b"},
		"don't e.g. U.S.A. foo.":         {"don't", "e.g", "u.s.a", "foo"},
		"a_b __x x_ 2_b":                 {"a_b", "__x", "x_", "2_b"},
		"x.1 1.x v1.2.3 www.example.com": {"x", "1", "1", "x", "v1.2.3", "www.example.com"},
		"a'b'c 'quoted' l'été":           {"a'b'c", "quoted", "l'été"},
		"10.0.0.1 2020-01-01T10:00":      {"10.0.0.1", "2020", "01", "01t10", "00"},
		"Quick quick QUICK":              {"quick", "quick", "quick"},
	} {
		if got := analyze(in); !reflect.DeepEqual(got, want) {
			t.Errorf("analyze(%q) = %q, want %q", in, got, want)
		}
	}
}
