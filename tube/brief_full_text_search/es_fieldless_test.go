package brief

import (
	"fmt"
	"net/url"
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

// narrowFixture makes, in both index modes, 40 file documents: ten
// about replication and families (i%4 == 0), four about leader election
// (i%10 == 3), the rest about replicas.
func narrowFixture(t *testing.T) (func(method, path, body string) (int, []byte), []string) {
	do := esTestServer(t)
	var ixs []string
	for _, mode := range []string{"index", "copyin"} {
		ix := "nr" + mode
		ixs = append(ixs, ix)
		if code, out := do("PUT", "/"+ix, string(FilesIndexBody(1))); code != 200 {
			t.Fatalf("create: %d %s", code, out)
		}
		var b strings.Builder
		for i := 0; i < 40; i++ {
			body := fmt.Sprintf("file %d about replicas", i)
			switch {
			case i%4 == 0:
				body = fmt.Sprintf("file %d about replication and families", i)
			case i%10 == 3:
				body = fmt.Sprintf("file %d about the leader election", i)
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
	}
	return do, ixs
}

// checkNarrowed runs q= searches and checks each finds its count of
// documents (want[0]), examines only its candidates (want[1]: those
// bleve narrowed the search to) and analyzes no document's text again.
func checkNarrowed(t *testing.T, do func(method, path, body string) (int, []byte), ixs []string, cases map[string][2]int) {
	t.Helper()
	for _, ix := range ixs {
		for q, w := range cases {
			want, cands := w[0], w[1]
			ex, tok := docsExamined.Load(), docTokenizations.Load()
			code, out := do("GET", "/"+ix+"/_search?track_total_hits=true&q="+url.QueryEscape(q), "")
			if code != 200 || !strings.Contains(string(out), fmt.Sprintf(`"value":%d`, want)) {
				t.Fatalf("%s q=%s: want %d hits: %d %s", ix, q, want, code, out)
			}
			if n := docsExamined.Load() - ex; n != int64(cands) {
				t.Errorf("%s q=%s: %d documents examined, want %d", ix, q, n, cands)
			}
			if n := docTokenizations.Load() - tok; n != 0 {
				t.Errorf("%s q=%s: %d document fields analyzed again", ix, q, n)
			}
		}
	}
}

// A search of several words (the web demo's q=leader election, each
// word a match over every field, any of them matching) is narrowed by
// bleve to the documents holding one of the words, as a bool query of
// should clauses is.
func TestES_SeveralWordSearchIsNarrowed(t *testing.T) {
	do, ixs := narrowFixture(t)
	checkNarrowed(t, do, ixs, map[string][2]int{
		"replication leader":  {14, 14},
		"replication +leader": {4, 4},
		"leader -election":    {0, 4}, // leader's candidates, all excluded
		"leader OR families":  {14, 14},
	})
}

// A wildcard search (q=raft*) finds its terms in the fields' term
// dictionaries, so bleve narrows it to the documents holding one of
// them and no document's text is analyzed again to match it.
func TestES_WildcardSearchIsNarrowed(t *testing.T) {
	do, ixs := narrowFixture(t)
	checkNarrowed(t, do, ixs, map[string][2]int{
		"famil*":            {10, 10},
		"*amili*":           {10, 10},
		"lead?r":            {4, 4},
		"body:elect*":       {4, 4},
		"famil* leader":     {14, 14},
		"replic* +elect*":   {4, 4},
		"title:nosuchword*": {0, 0},
	})
}

// A phrase search reads its words' positions from the index (term
// vectors) instead of analyzing each candidate's text again, with the
// same answers: a stop word keeps its place ("about the leader" matches
// "about the leader election"; "about leader" does not).
func TestES_PhraseSearchUsesPositions(t *testing.T) {
	do, ixs := narrowFixture(t)
	checkNarrowed(t, do, ixs, map[string][2]int{
		`"leader election"`:             {4, 4},
		`"about the leader"`:            {4, 4},
		`"about leader"`:                {0, 4},
		`"election leader"`:             {0, 4},
		`"replication and families"`:    {10, 10},
		`"replication families" leader`: {4, 14}, // "and" keeps its place
		`body:"the leader election"`:    {4, 4},
	})
}
