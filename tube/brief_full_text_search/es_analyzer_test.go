package brief

import (
	"context"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/glycerine/blake3"
)

// esTestServer is a one-node cluster's ES API, for tests.
func esTestServer(t *testing.T) func(method, path, body string) (int, []byte) {
	t.Helper()
	lc, err := StartLocalCluster(context.Background(), LocalClusterConfig{Nodes: 1, HTTPHost: "127.0.0.1"})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(lc.Close)
	return func(method, path, body string) (int, []byte) {
		t.Helper()
		req, _ := http.NewRequest(method, lc.URLs[0]+path, strings.NewReader(body))
		req.Header.Set("Content-Type", "application/json")
		resp, err := http.DefaultClient.Do(req)
		if err != nil {
			t.Fatal(err)
		}
		b, _ := io.ReadAll(resp.Body)
		resp.Body.Close()
		return resp.StatusCode, b
	}
}

// foundIDs is the sorted ids a search found.
func foundIDs(t *testing.T, out []byte) string {
	t.Helper()
	var r struct {
		Hits struct {
			Hits []struct {
				ID string `json:"_id"`
			}
		}
	}
	if err := json.Unmarshal(out, &r); err != nil {
		t.Fatalf("search reply %s", out)
	}
	var ids []string
	for _, h := range r.Hits.Hits {
		ids = append(ids, h.ID)
	}
	sortStrings(ids)
	return strings.Join(ids, ",")
}

func sortStrings(a []string) {
	for i := 1; i < len(a); i++ {
		for j := i; j > 0 && a[j] < a[j-1]; j-- {
			a[j], a[j-1] = a[j-1], a[j]
		}
	}
}

// A text field's analyzer (mappings "analyzer", and "search_analyzer"
// for its queries) is the one ES's built-in of that name is, at index
// and at query time alike: english stems and drops stop words, simple
// splits at non-letters, whitespace keeps case, keyword keeps the whole
// value, stop is simple without stop words.
func TestES_FieldAnalyzers(t *testing.T) {
	do := esTestServer(t)
	mapping := `{"mappings":{"properties":{
		"en":{"type":"text","analyzer":"english"},
		"std":{"type":"text"},
		"simple":{"type":"text","analyzer":"simple"},
		"ws":{"type":"text","analyzer":"whitespace"},
		"kw":{"type":"text","analyzer":"keyword"},
		"stop":{"type":"text","analyzer":"stop"},
		"ensearch":{"type":"text","analyzer":"standard","search_analyzer":"english"}}}}`
	if code, out := do("PUT", "/an", mapping); code != 200 {
		t.Fatalf("create: %d %s", code, out)
	}
	docs := []string{
		`{"en":"Families went camping","std":"Families went camping","simple":"Foo-Bar9baz","ws":"Foo bar","kw":"New York","stop":"the quick fox","ensearch":"famili"}`,
		`{"en":"A family camp by the sea","std":"A family camp by the sea","simple":"foo","ws":"foo","kw":"new york","stop":"quick","ensearch":"family"}`,
	}
	var bulk strings.Builder
	for i, d := range docs {
		fmt.Fprintf(&bulk, "{\"index\":{\"_id\":\"%d\"}}\n%s\n", i+1, d)
	}
	if code, out := do("POST", "/an/_bulk?refresh=true", bulk.String()); code != 200 || strings.Contains(string(out), `"errors":true`) {
		t.Fatalf("bulk: %d %s", code, out)
	}
	for _, c := range []struct{ query, want string }{
		{`{"match":{"en":"family"}}`, "1,2"},
		{`{"match":{"en":"camps"}}`, "1,2"},
		{`{"match":{"en":"the"}}`, ""},
		{`{"match_phrase":{"en":"family camping"}}`, "2"},
		{`{"match_phrase":{"en":"camps at the sea"}}`, "2"},
		{`{"match_phrase":{"en":"camp sea"}}`, ""},
		{`{"match":{"std":"family"}}`, "2"},
		{`{"match":{"std":"the"}}`, "2"},
		{`{"multi_match":{"query":"families","fields":["en","std"]}}`, "1,2"},
		{`{"query_string":{"query":"en:families"}}`, "1,2"},
		{`{"match":{"simple":"bar"}}`, "1"},
		{`{"match":{"simple":"foo"}}`, "1,2"},
		{`{"match":{"ws":"foo"}}`, "2"},
		{`{"match":{"ws":"Foo"}}`, "1"},
		{`{"match":{"kw":"New York"}}`, "1"},
		{`{"match":{"kw":"york"}}`, ""},
		{`{"match":{"stop":"the"}}`, ""},
		{`{"match":{"stop":"quick"}}`, "1,2"},
		{`{"match":{"ensearch":"families"}}`, "1"},
		{`{"bool":{"must":[{"match":{"en":"family"}}],"filter":[{"exists":{"field":"kw"}}]}}`, "1,2"},
	} {
		code, out := do("POST", "/an/_search", `{"query":`+c.query+`}`)
		if code != 200 {
			t.Fatalf("%s: %d %s", c.query, code, out)
		}
		if got := foundIDs(t, out); got != c.want {
			t.Errorf("%s: hits %q, want %q", c.query, got, c.want)
		}
	}
	// the highlighter marks what the field's analyzer matched
	_, out := do("POST", "/an/_search", `{"query":{"match":{"en":"family"}},"highlight":{"fields":{"en":{}}}}`)
	if !strings.Contains(string(out), "<em>Families</em> went camping") || !strings.Contains(string(out), "A <em>family</em> camp") {
		t.Fatalf("highlight: %s", out)
	}
	// an analyzer ES does not have is refused when the mapping is made
	if code, out := do("PUT", "/bad", `{"mappings":{"properties":{"t":{"type":"text","analyzer":"klingon"}}}}`); code != 400 || !strings.Contains(string(out), "klingon") {
		t.Fatalf("unknown analyzer: %d %s", code, out)
	}
}

// Files indexed by path and files copied in are analyzed alike: an
// english body finds "family" for "families", either way.
func TestES_EnglishFilesByPathAndCopied(t *testing.T) {
	do := esTestServer(t)
	dir := t.TempDir()
	a := filepath.Join(dir, "a.txt")
	b := filepath.Join(dir, "b.txt")
	os.WriteFile(a, []byte("Families went camping"), 0o644)
	os.WriteFile(b, []byte("A family camp"), 0o644)
	for _, mode := range []string{"index", "copyin"} {
		idx := "files" + mode
		if code, out := do("PUT", "/"+idx, `{"mappings":{"properties":{"body":{"type":"text","analyzer":"english"}}}}`); code != 200 {
			t.Fatalf("%s create: %d %s", mode, code, out)
		}
		var bulk strings.Builder
		for _, p := range []string{a, b} {
			bulk.WriteString("{\"index\":{}}\n")
			if mode == "index" {
				content, _ := os.ReadFile(p)
				sum := blake3.Sum256(content)
				line, _ := json.Marshal(map[string]string{"path": p, "rel": filepath.Base(p), "blake3": hex.EncodeToString(sum[:])})
				bulk.Write(line)
			} else {
				d, _ := fileDoc(p, filepath.Base(p))
				bulk.Write(d.Source)
			}
			bulk.WriteString("\n")
		}
		q := "?refresh=true"
		if mode == "index" {
			q += "&brief_files=true"
		}
		if code, out := do("POST", "/"+idx+"/_bulk"+q, bulk.String()); code != 200 || strings.Contains(string(out), `"errors":true`) {
			t.Fatalf("%s bulk: %d %s", mode, code, out)
		}
		_, out := do("POST", "/"+idx+"/_search", `{"query":{"match":{"body":"families"}}}`)
		if got := foundIDs(t, out); strings.Count(got, ",") != 1 {
			t.Fatalf("brief %s: families finds %q, want both files", mode, got)
		}
	}
}
