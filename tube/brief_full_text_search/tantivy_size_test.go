package brief

import (
	"bufio"
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"os"
	"os/exec"
	"path/filepath"
	"strconv"
	"strings"
	"testing"
	"time"

	zap "github.com/glycerine/zapx/v17"
)

// TestTantivySizeComparison indexes a directory of files as brief index
// (by path) and brief copyin do, and as tantivy would the same documents
// with a schema like brief's (test_vectors/tantivy_size), twice: with its
// own analysis, and with brief's tokens (so the encodings alone differ);
// and logs the indexes' sizes side by side. tantivy's is merged into one segment;
// brief's is as its merges left it (one, for a small directory). Run it on any directory:
//
//	BRIEF_COMPARE_TANTIVY=~/rpc_hybrid go test -run TestTantivySizeComparison -v
//
// It needs cargo and tantivy's crates in cargo's cache (it builds
// offline). BRIEF_TANTIVY_TARGET names a cargo target directory to keep
// the build between runs; else it is a temporary one.
func TestTantivySizeComparison(t *testing.T) {
	corpus := os.Getenv("BRIEF_COMPARE_TANTIVY")
	if corpus == "" {
		t.Skip("BRIEF_COMPARE_TANTIVY=dir compares brief's index of dir with tantivy's")
	}
	if strings.HasPrefix(corpus, "~/") {
		home, _ := os.UserHomeDir()
		corpus = filepath.Join(home, corpus[2:])
	}
	corpus, err := filepath.Abs(corpus)
	if err != nil {
		t.Fatal(err)
	}
	cargo, err := exec.LookPath("cargo")
	if err != nil {
		t.Skip("no cargo")
	}
	tmp := t.TempDir()

	// the documents brief indexes from the directory
	var docs, docsTok bytes.Buffer
	// brief's tokens of a text field, as [term, position] pairs
	toks := func(a *esAnalyzer, text string) [][2]any {
		slab, _ := esTokenizeInto(a, []byte(text), nil, nil)
		out := make([][2]any, len(slab))
		for i, tk := range slab {
			out[i] = [2]any{string(tk.Term), tk.Position}
		}
		return out
	}
	var bulkFI, bulkFC [][]byte
	var fi, fc []byte
	n := 0
	err = walkDirDocs(corpus, nil, nil, FileRefSpec, func(d WriteReq, p string) error {
		rel, _ := filepath.Rel(corpus, p)
		b, err := os.ReadFile(p)
		if err != nil {
			return err
		}
		src := fileSource(p, rel, b)
		line, _ := json.Marshal(map[string]any{"id": d.ID, "src": json.RawMessage(src)})
		docs.Write(append(line, '\n'))
		var m map[string]string
		json.Unmarshal(src, &m)
		line, _ = json.Marshal(map[string]any{"id": d.ID, "src": json.RawMessage(src), "tok": map[string]any{
			"title": toks(esAnalyzers["english"], m["title"]),
			"path":  toks(esStandard, m["path"]),
			"body":  toks(esAnalyzers["english"], m["body"]),
		}})
		docsTok.Write(append(line, '\n'))
		action := fmt.Appendf(nil, "{\"index\":{\"_id\":%q}}\n", d.ID)
		fi = append(append(append(fi, action...), FileRefLine(d.Ref)...), '\n')
		fc = append(append(append(fc, action...), src...), '\n')
		if n++; n%200 == 0 {
			bulkFI, bulkFC = append(bulkFI, fi), append(bulkFC, fc)
			fi, fc = nil, nil
		}
		return nil
	}, nil)
	if err != nil {
		t.Fatal(err)
	}
	if len(fi) > 0 {
		bulkFI, bulkFC = append(bulkFI, fi), append(bulkFC, fc)
	}
	if n == 0 {
		t.Fatalf("%s: no documents", corpus)
	}
	input, inputTok := filepath.Join(tmp, "docs.jsonl"), filepath.Join(tmp, "docs_tok.jsonl")
	if err := os.WriteFile(input, docs.Bytes(), 0o600); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(inputTok, docsTok.Bytes(), 0o600); err != nil {
		t.Fatal(err)
	}

	// brief: one node on disk; by path (fi) and copied in (fc)
	data := filepath.Join(tmp, "brief")
	if err := os.MkdirAll(data, 0o700); err != nil {
		t.Fatal(err)
	}
	lc, err := StartLocalCluster(context.Background(), LocalClusterConfig{Nodes: 1, DataDir: data, HTTPHost: "127.0.0.1"})
	if err != nil {
		t.Fatal(err)
	}
	defer lc.Close()
	do := func(method, path string, body []byte) []byte {
		req, _ := http.NewRequest(method, lc.URLs[0]+path, bytes.NewReader(body))
		req.Header.Set("Content-Type", "application/json")
		resp, err := http.DefaultClient.Do(req)
		if err != nil {
			t.Fatal(err)
		}
		defer resp.Body.Close()
		out, _ := io.ReadAll(resp.Body)
		if resp.StatusCode != 200 || bytes.Contains(out, []byte(`"errors":true`)) {
			t.Fatalf("%s %s: %d %.400s", method, path, resp.StatusCode, out)
		}
		return out
	}
	for _, ix := range []struct {
		name, q string
		bulks   [][]byte
	}{{"fi", "?brief_files=true", bulkFI}, {"fc", "", bulkFC}} {
		do("PUT", "/"+ix.name, FilesIndexBody(0))
		for _, b := range ix.bulks {
			do("POST", "/"+ix.name+"/_bulk"+ix.q, b)
		}
		do("POST", "/"+ix.name+"/_refresh", nil)
	}

	// tantivy
	target := os.Getenv("BRIEF_TANTIVY_TARGET")
	if target == "" {
		target = filepath.Join(tmp, "target")
	}
	build := exec.Command(cargo, "build", "--offline", "--release", "--quiet")
	build.Dir = "test_vectors/tantivy_size"
	build.Env = append(os.Environ(), "CARGO_TARGET_DIR="+target)
	if out, err := build.CombinedOutput(); err != nil {
		t.Skipf("building test_vectors/tantivy_size: %v\n%s", err, out)
	}
	runTantivy := func(in, dir string) map[string]int64 {
		out, err := exec.Command(filepath.Join(target, "release", "tantivy_size"), in, filepath.Join(tmp, dir)).CombinedOutput()
		if err != nil {
			t.Fatalf("tantivy_size: %v\n%s", err, out)
		}
		tv := map[string]int64{}
		sc := bufio.NewScanner(bytes.NewReader(out))
		for sc.Scan() {
			if k, v, ok := strings.Cut(sc.Text(), " "); ok {
				tv[k], _ = strconv.ParseInt(v, 10, 64)
			}
		}
		if tv["docs"] != int64(n) {
			t.Fatalf("tantivy indexed %d documents, brief %d\n%s", tv["docs"], n, out)
		}
		return tv
	}
	tvOwn, tvBrief := runTantivy(input, "tantivy"), runTantivy(inputTok, "tantivy_tok")

	mb := func(b int64) string { return fmt.Sprintf("%.2f MB", float64(b)/1e6) }
	t.Logf("%s: %d documents", corpus, n)
	for _, ix := range []string{"fi", "fc"} {
		// persisting and merging go on after refresh: wait for the
		// segments on disk to hold the n documents, unchanged a moment
		var size int64
		var segs int
		var docs, positions uint64
		for k, stable := 0, 0; stable < 2; k++ {
			if k == 600 {
				t.Fatalf("brief %s: segments on disk hold %d documents of %d", ix, docs, n)
			}
			time.Sleep(100 * time.Millisecond)
			s2, g2, d2, p2 := briefIndexSize(t, data, ix)
			if d2 == uint64(n) && s2 == size && g2 == segs {
				stable++
			} else {
				stable = 0
			}
			size, segs, docs, positions = s2, g2, d2, p2
		}
		t.Logf("brief %s: %s in %d segment(s); text fields %d positions", ix, mb(size), segs, positions)
	}
	for _, r := range []struct {
		name string
		tv   map[string]int64
	}{{"tantivy, its own analysis", tvOwn}, {"tantivy, brief's tokens", tvBrief}} {
		tv := r.tv
		t.Logf("%s: %s; text fields %d positions, %d terms; all fields %d terms, %d postings", r.name, mb(tv["total"]),
			tv["text_positions"], tv["text_terms"], tv["all_terms"], tv["all_postings"])
		t.Logf("  positions %s (%.2f B/position), postings %s, term dictionary %s, fast fields %s, field norms %s, store %s",
			mb(tv["positions"]), float64(tv["positions"])/float64(max(tv["text_positions"], 1)),
			mb(tv["postings"]), mb(tv["termdict"]), mb(tv["fast"]), mb(tv["fieldnorms"]), mb(tv["store"]))
	}
}

// briefIndexSize: the bytes of index ix's bleve segments under data,
// how many, their documents, and the positions of their text fields
// (their lengths: a position a token). A segment a merge has just
// dropped may be gone before it is opened: it is skipped.
func briefIndexSize(t *testing.T, data, ix string) (size int64, segs int, docs, positions uint64) {
	t.Helper()
	paths, _ := filepath.Glob(filepath.Join(data, "*", ix+"-*", "*", "bleve", "store", "*.zap"))
	for _, p := range paths {
		fi, err := os.Stat(p)
		if err != nil {
			continue
		}
		s, err := zap.NewBlockLocsPlugin().Open(p)
		if err != nil {
			continue
		}
		size += fi.Size()
		segs++
		docs += s.Count()
		for _, f := range []string{"body", "title", "path"} {
			if _, _, total, ok := s.(*zap.Segment).FieldLengths(f); ok {
				positions += total
			}
		}
		s.Close()
	}
	return size, segs, docs, positions
}
