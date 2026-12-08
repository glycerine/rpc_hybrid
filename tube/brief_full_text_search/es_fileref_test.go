package brief

import (
	"context"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"os"
	"strings"
	"testing"
	"time"

	"github.com/glycerine/blake3"
)

// _bulk?brief_files=true writes files by path: each document line names
// a file on the server's disk, with the hash of its content; the server
// reads it, and keeps the document by path. Only a client that knows a
// file's content can index it so: a wrong hash is refused, and nothing
// of the file is returned.
func TestES_BulkFilesByPath(t *testing.T) {
	lc, err := StartLocalCluster(context.Background(), LocalClusterConfig{Nodes: 1, HTTPHost: "127.0.0.1"})
	if err != nil {
		t.Fatal(err)
	}
	defer lc.Close()
	do := func(method, path, body string) (int, []byte) {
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
	dir := t.TempDir()
	p := writeText(t, dir, "a.txt", "zebra", 4096)
	secret := writeText(t, dir, "secret.txt", "password", 100)
	content, _ := os.ReadFile(p)
	sum := blake3.Sum256(content)
	line := func(path, rel, hash string) string {
		b, _ := json.Marshal(map[string]string{"path": path, "rel": rel, "blake3": hash})
		return "{\"index\":{}}\n" + string(b) + "\n"
	}
	code, out := do("POST", "/files/_bulk?refresh=true&brief_files=true",
		line(p, "a.txt", hex.EncodeToString(sum[:]))+
			line(secret, "secret.txt", hex.EncodeToString(sum[:]))) // not secret's hash
	var br struct {
		Errors bool
		Items  []map[string]struct {
			ID     string `json:"_id"`
			Status int
			Error  json.RawMessage
		}
	}
	if code != 200 || json.Unmarshal(out, &br) != nil || len(br.Items) != 2 {
		t.Fatalf("bulk: %d %s", code, out)
	}
	if it := br.Items[0]["index"]; it.Status != 201 || it.ID != fileDocID(p) {
		t.Fatalf("by path: %+v", it)
	}
	if it := br.Items[1]["index"]; it.Status != 400 || strings.Contains(string(it.Error), "password") {
		t.Fatalf("wrong hash: %+v %s", it, it.Error)
	}
	if code, b := do("GET", "/files/_source/"+fileDocID(p), ""); code != 200 || string(b) != string(fileSource(p, "a.txt", content))+"\n" {
		t.Fatalf("_source: %d %s", code, b)
	}
	if _, b := do("POST", "/files/_search", `{"query":{"match":{"body":"zebra"}}}`); !strings.Contains(string(b), `"value":1`) {
		t.Fatalf("search zebra: %s", b)
	}
	if code, _ := do("GET", "/files/_doc/"+fileDocID(secret), ""); code != 404 {
		t.Fatalf("secret indexed: %d", code)
	}
	// the file changes: reads name it, and say so, rather than return
	// its new content; a search still lists it, without its body
	later := time.Now().Add(time.Hour)
	os.Chtimes(p, later, later)
	for _, path := range []string{"/files/_doc/", "/files/_source/"} {
		code, b := do("GET", path+fileDocID(p), "")
		if code != 500 || !strings.Contains(string(b), p) || !strings.Contains(string(b), "changed") {
			t.Fatalf("GET %s of a changed file: %d %s", path, code, b)
		}
	}
	_, b := do("POST", "/files/_search", `{"query":{"match_all":{}}}`)
	if !strings.Contains(string(b), fmt.Sprintf(`"url":"file://%s"`, p)) || strings.Contains(string(b), "zebra") {
		t.Fatalf("search after the file changed: %s", b)
	}
}

// One request's files count against the request size limit as if their
// text had been sent: past it, a file is refused (413) to be sent again.
func TestReadFileItemBudget(t *testing.T) {
	dir := t.TempDir()
	p := writeText(t, dir, "a.txt", "zebra", 4096)
	content, _ := os.ReadFile(p)
	sum := blake3.Sum256(content)
	line, _ := json.Marshal(map[string]string{"path": p, "rel": "a.txt", "blake3": hex.EncodeToString(sum[:])})
	budget := int64(len(content)) + 10
	if _, _, e := readFileItem(line, &budget); e != nil || budget != 10 {
		t.Fatalf("first: %v, budget left %d", e, budget)
	}
	if _, _, e := readFileItem(line, &budget); e == nil || e.Status != 413 || !strings.Contains(e.Reason, p) {
		t.Fatalf("over budget: %v", e)
	}
}
