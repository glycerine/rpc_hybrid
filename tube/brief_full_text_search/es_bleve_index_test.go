package brief

import (
	"bytes"
	"context"
	"io"
	"net/http"
	"sort"
	"strings"
	"testing"
	"time"
)

// A shard of an ES index indexes its documents into bleve as the ES
// engine indexes them (esBleveDoc): a text field's terms are the
// standard analyzer's ("families", not en_255's stem "famili"), a
// keyword field's its values, a field added by dynamic mapping too.
func TestESIndexBleveViews(t *testing.T) {
	lc, err := StartLocalCluster(context.Background(), LocalClusterConfig{Nodes: 1, DataDir: t.TempDir(), HTTPHost: "127.0.0.1"})
	if err != nil {
		t.Fatal(err)
	}
	defer lc.Close()
	do := func(method, path, body string) {
		req, _ := http.NewRequest(method, lc.URLs[0]+path, strings.NewReader(body))
		req.Header.Set("Content-Type", "application/json")
		resp, err := http.DefaultClient.Do(req)
		if err != nil {
			t.Fatal(err)
		}
		b, _ := io.ReadAll(resp.Body)
		resp.Body.Close()
		if resp.StatusCode >= 300 {
			t.Fatalf("%s %s: %d %s", method, path, resp.StatusCode, b)
		}
	}
	do("PUT", "/v", `{"settings":{"number_of_shards":1},"mappings":{"properties":{"title":{"type":"text"},"tag":{"type":"keyword"}}}}`)
	do("POST", "/v/_bulk?refresh=true", `{"index":{"_id":"1"}}
{"title":"Families Running","tag":"Big Cats","added":"dynamic words"}
`)
	lr := lc.Nodes[0].local(ShardKey{"v", 0})
	if lr == nil {
		t.Fatal("no shard 0 of v")
	}
	terms := func(field string) string {
		fd, err := lr.sh.idx.FieldDict(field)
		if err != nil {
			t.Fatal(err)
		}
		defer fd.Close()
		var out []string
		for e, err := fd.Next(); e != nil && err == nil; e, err = fd.Next() {
			out = append(out, e.Term)
		}
		sort.Strings(out)
		return strings.Join(out, ",")
	}
	want := map[string]string{"title": "families,running", "tag": "Big Cats", "added": "dynamic,words", "added.keyword": "dynamic words"}
	deadline := time.Now().Add(10 * time.Second)
	for {
		got := map[string]string{}
		ok := true
		for f, w := range want {
			got[f] = terms(f)
			ok = ok && got[f] == w
		}
		if ok {
			return
		}
		if time.Now().After(deadline) {
			var b bytes.Buffer
			for f := range want {
				b.WriteString(f + "=[" + got[f] + "] ")
			}
			t.Fatalf("bleve terms %s; want %v", b.String(), want)
		}
		time.Sleep(20 * time.Millisecond)
	}
}
