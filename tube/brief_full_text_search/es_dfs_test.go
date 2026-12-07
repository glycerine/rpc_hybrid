package brief

// File naming: es_*.go files hold the REST core that the OpenSearch and
// Elasticsearch dialects share (named for the API both inherited, not
// for Elasticsearch alone); os_*.go files hold what only OpenSearch has.
// See the header of es_http.go.

import (
	"fmt"
	"math/rand"
	"strings"
	"testing"
)

// TestES_DFS: search_type=dfs_query_then_fetch scores with corpus-wide
// statistics (DETAILED_DESIGN §20.9): over a 4-shard index every score
// equals the score over a 1-shard index of the same documents, for each
// scoring query kind; without DFS the per-shard statistics differ.
func TestES_DFS(t *testing.T) {
	e := newES(t)
	words := []string{"alpha", "beta", "gamma", "delta", "omega", "zeta"}
	rng := rand.New(rand.NewSource(11))
	var nd strings.Builder
	for i := 0; i < 60; i++ {
		n := 2 + rng.Intn(8)
		var b []string
		for j := 0; j < n; j++ {
			// skewed: alpha is rare, beta common
			w := words[rng.Intn(len(words))]
			if w == "alpha" && rng.Intn(3) > 0 {
				w = "beta"
			}
			b = append(b, w)
		}
		tag := []string{"red", "green", "blue"}[rng.Intn(3)]
		fmt.Fprintf(&nd, "{\"index\":{\"_id\":\"d%02d\"}}\n{\"body\":%q,\"tag\":%q}\n", i, strings.Join(b, " "), tag)
	}
	mapping := `"mappings":{"properties":{"body":{"type":"text"},"tag":{"type":"keyword"}}}`
	e.must(200, "PUT", "/one", `{"settings":{"number_of_shards":1},`+mapping+`}`)
	e.must(200, "PUT", "/four", `{"settings":{"number_of_shards":4},`+mapping+`}`)
	e.must(200, "POST", "/one/_bulk?refresh=true", nd.String())
	e.must(200, "POST", "/four/_bulk?refresh=true", nd.String())
	scores := func(path, q string) map[string]float64 {
		out := map[string]float64{}
		for _, h := range get(e.must(200, "POST", path, `{"size":100,"query":`+q+`}`), "hits.hits").([]any) {
			out[get(h, "_id").(string)] = get(h, "_score").(float64)
		}
		return out
	}
	sensitive := false
	for _, q := range []string{
		`{"match":{"body":"alpha beta"}}`,
		`{"match_phrase":{"body":"alpha beta"}}`,
		`{"term":{"tag":"red"}}`,
		`{"bool":{"must":[{"match":{"body":"omega"}},{"term":{"tag":"blue"}}],"should":[{"match":{"body":"alpha"}}]}}`,
		`{"multi_match":{"query":"gamma zeta","fields":["body","tag"]}}`,
	} {
		want := scores("/one/_search", q)
		got := scores("/four/_search?search_type=dfs_query_then_fetch", q)
		if len(want) == 0 || len(got) != len(want) {
			t.Fatalf("%s: %d hits with dfs, %d on one shard", q, len(got), len(want))
		}
		for id, w := range want {
			if !closeF(got[id], w) {
				t.Fatalf("%s: %s scores %v with dfs, %v on one shard", q, id, got[id], w)
			}
		}
		for id, s := range scores("/four/_search", q) {
			if !closeF(s, want[id]) {
				sensitive = true
			}
		}
	}
	if !sensitive {
		t.Fatal("per-shard scores equal the global ones: the corpus does not exercise DFS")
	}
}
