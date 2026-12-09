package brief

import (
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"testing"
)

// A search that names no field (the web demo's q=word, query_string
// over "*") and one bleve cannot narrow (a must_not) answer from the
// index's term statistics: no document's text is analyzed again, which
// cost a hundred times a narrowed search on a few hundred files. Files
// indexed by path and copied in alike.
func TestES_SearchesDoNotReanalyzeDocuments(t *testing.T) {
	do := esTestServer(t)
	for _, mode := range []string{"index", "copyin"} {
		ix := "fl" + mode
		if code, out := do("PUT", "/"+ix, string(FilesIndexBody(1))); code != 200 {
			t.Fatalf("create: %d %s", code, out)
		}
		var b strings.Builder
		for i := 0; i < 40; i++ {
			body := fmt.Sprintf("file %d about replicas", i)
			if i%4 == 0 {
				body = fmt.Sprintf("file %d about replication and families", i)
			}
			fmt.Fprintf(&b, "{\"index\":{\"_id\":\"d%02d\"}}\n", i)
			if mode == "index" {
				b.Write(writeTempFileLine(t, body))
			} else {
				b.Write(fileSource("/x/f.txt", "f.txt", []byte(body)))
			}
			b.WriteString("\n")
		}
		q := "?refresh=true"
		if mode == "index" {
			q += "&brief_files=true"
		}
		if code, out := do("POST", "/"+ix+"/_bulk"+q, b.String()); code != 200 || strings.Contains(string(out), `"errors":true`) {
			t.Fatalf("bulk: %d %s", code, out)
		}
		for _, c := range []struct {
			name, path, body string
			want             int
		}{
			{"fieldless q=", "/" + ix + "/_search?q=replication&track_total_hits=true", "", 10},
			{"fieldless q= stemmed", "/" + ix + "/_search?q=family&track_total_hits=true", "", 10},
			{"must_not", "/" + ix + "/_search?track_total_hits=true", `{"query":{"bool":{"must_not":[{"match":{"body":"replication"}}]}}}`, 30},
		} {
			before := docTokenizations.Load()
			method := "GET"
			if c.body != "" {
				method = "POST"
			}
			code, out := do(method, c.path, c.body)
			if code != 200 || !strings.Contains(string(out), fmt.Sprintf(`"value":%d`, c.want)) {
				t.Fatalf("%s %s: %d %s", mode, c.name, code, out)
			}
			if n := docTokenizations.Load() - before; n != 0 {
				t.Errorf("brief %s, %s: %d document fields analyzed again", mode, c.name, n)
			}
		}
	}
}

// writeTempFileLine writes body to a new file and returns its by-path
// bulk line (_bulk?brief_files=true).
func writeTempFileLine(t *testing.T, body string) []byte {
	t.Helper()
	p := filepath.Join(t.TempDir(), "f.txt")
	if err := os.WriteFile(p, []byte(body), 0o644); err != nil {
		t.Fatal(err)
	}
	w, ok := FileRefSpec(p, "f.txt")
	if !ok {
		t.Fatalf("FileRefSpec %s", p)
	}
	return FileRefLine(w.Ref)
}
