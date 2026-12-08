package brief

import (
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"
)

// A search of an index with no documents, or of one that does not exist,
// answers at once with an error saying so (and how to add documents),
// instead of leaving the page waiting with nothing to show.
func TestWebDemo_EmptyOrMissingIndexSaysSo(t *testing.T) {
	c := newTestCluster(t, "a", "b", "c")
	api := httptest.NewServer(NewHTTPHandler(c.any()))
	defer api.Close()
	c.createIndex("empty", 2)
	cl := &http.Client{Timeout: 10 * time.Second}
	for _, tc := range []struct{ index, want string }{
		{"empty", `no documents in index "empty"`},
		{"absent", `index "absent" does not exist`},
	} {
		demo := httptest.NewServer(NewWebDemoHandler(api.URL, tc.index))
		t0 := time.Now()
		resp, err := cl.Get(demo.URL + "/api/search?q=hello")
		if err != nil {
			demo.Close()
			t.Fatalf("%s: search did not answer: %v", tc.index, err)
		}
		var d demoResponse
		json.NewDecoder(resp.Body).Decode(&d)
		resp.Body.Close()
		demo.Close()
		took := time.Since(t0)
		if !strings.Contains(d.Error, tc.want) || !strings.Contains(d.Error, "brief index") {
			t.Fatalf("%s: status %d after %v, error %q: want it to contain %q and say how to add documents", tc.index, resp.StatusCode, took, d.Error, tc.want)
		}
		if took > 5*time.Second {
			t.Fatalf("%s: took %v", tc.index, took)
		}
	}
}
