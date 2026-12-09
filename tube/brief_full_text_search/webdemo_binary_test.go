package brief

import (
	"context"
	"fmt"
	"io"
	"net/http"
	"strings"
	"testing"
)

// brief's own clients ask _search for BriefSearchContentType and get a
// BriefSearchResp: totals, and per hit its title, url and a snippet,
// without the document's whole text. Files indexed by path and copied in.
func TestES_BinarySearchForBriefClients(t *testing.T) {
	lc, err := StartLocalCluster(context.Background(), LocalClusterConfig{Nodes: 1, HTTPHost: "127.0.0.1"})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(lc.Close)
	base := lc.URLs[0]
	do := func(method, path, body string) (int, []byte) {
		t.Helper()
		req, _ := http.NewRequest(method, base+path, strings.NewReader(body))
		req.Header.Set("Content-Type", "application/json")
		resp, err := http.DefaultClient.Do(req)
		if err != nil {
			t.Fatal(err)
		}
		b, _ := io.ReadAll(resp.Body)
		resp.Body.Close()
		return resp.StatusCode, b
	}
	filler := strings.Repeat("unrelated filler words here. ", 400) // ~12 KB
	for _, mode := range []string{"index", "copyin"} {
		ix := "bin" + mode
		if code, out := do("PUT", "/"+ix, string(FilesIndexBody(1))); code != 200 {
			t.Fatalf("create: %d %s", code, out)
		}
		var b strings.Builder
		for i := 0; i < 12; i++ {
			body := filler + fmt.Sprintf("file %d is about otters", i)
			if i%3 == 0 {
				body = filler + fmt.Sprintf("file %d is about <replication> & more", i)
			}
			fmt.Fprintf(&b, "{\"index\":{\"_id\":\"d%02d\"}}\n", i)
			if mode == "index" {
				b.Write(writeTempFileLine(t, body))
			} else {
				b.Write(fileSource(fmt.Sprintf("/x/f%02d.txt", i), "f.txt", []byte(body)))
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
		req, _ := http.NewRequest("GET", base+"/"+ix+"/_search?q=replication&size=10&track_total_hits=true", nil)
		req.Header.Set("Accept", BriefSearchContentType)
		resp, err := http.DefaultClient.Do(req)
		if err != nil {
			t.Fatal(err)
		}
		raw, _ := io.ReadAll(resp.Body)
		resp.Body.Close()
		if resp.StatusCode != 200 || resp.Header.Get("Content-Type") != BriefSearchContentType {
			t.Fatalf("%s: %d %q %.300s", mode, resp.StatusCode, resp.Header.Get("Content-Type"), raw)
		}
		var sr BriefSearchResp
		if _, err := sr.UnmarshalMsg(raw); err != nil {
			t.Fatalf("%s: decode: %v", mode, err)
		}
		if sr.Total != 4 || sr.TotalRelation != "eq" || len(sr.Hits) != 4 {
			t.Fatalf("%s: %+v", mode, sr)
		}
		for _, h := range sr.Hits {
			if h.Index != ix || h.ID == "" || h.Score <= 0 || h.Title == "" || h.URL == "" ||
				!strings.Contains(h.Snippet, "&lt;<b>replication</b>&gt; &amp; more") || len(h.Snippet) > 400 {
				t.Fatalf("%s: hit %+v", mode, h)
			}
		}
		if len(raw) > 4000 {
			t.Errorf("%s: %d bytes for 4 hits: whole documents sent", mode, len(raw))
		}
		// without asking: OpenSearch JSON, as before
		code, out := do("GET", "/"+ix+"/_search?q=replication&size=1", "")
		if code != 200 || !strings.Contains(string(out), `"_source"`) {
			t.Fatalf("%s: json: %d %.200s", mode, code, out)
		}
	}
}
