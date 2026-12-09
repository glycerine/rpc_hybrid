package brief

import (
	"bufio"
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"io/fs"
	"net"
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
// and logs the indexes' sizes side by side. With docker and Quickwit's
// image (BRIEF_QUICKWIT_IMAGE, default quickwit/quickwit:latest, pulled
// beforehand) it indexes the documents with Quickwit too, and logs its
// split, documents and index, beside brief's documents and index. tantivy's is merged into one segment;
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
	var docs, docsTok, qwDocs bytes.Buffer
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
		qwDocs.Write(append(append([]byte(nil), src...), '\n'))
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
	closed := false
	defer func() {
		if !closed {
			lc.Close()
		}
	}()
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
	qw, qwWhy := runQuickwit(t, tmp, qwDocs.Bytes(), n)

	mb := func(b int64) string { return fmt.Sprintf("%.2f MB", float64(b)/1e6) }
	indexSize := map[string]int64{}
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
		indexSize[ix] = size
	}
	// the documents: each shard's yogadb store, flushed when the
	// cluster closes
	lc.Close()
	closed = true
	for _, ix := range []string{"fi", "fc"} {
		docsSize := dirSize(t, data, ix+"-*", "docs.yoga")
		t.Logf("brief %s documents and index: %s (documents %s, index %s)", ix,
			mb(docsSize+indexSize[ix]), mb(docsSize), mb(indexSize[ix]))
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
	if qw == nil {
		t.Logf("quickwit: not run: %s", qwWhy)
		return
	}
	t.Logf("quickwit documents and index: %s (documents %s, index %s) in 1 split; its default tokenizer, no stemming",
		mb(qw["total"]), mb(qw["store"]), mb(qw["total"]-qw["store"]))
	t.Logf("  positions %s, postings %s, term dictionary %s, fast fields %s, field norms %s, hotcache and footer %s",
		mb(qw["pos"]), mb(qw["idx"]), mb(qw["term"]), mb(qw["fast"]), mb(qw["fieldnorm"]),
		mb(qw["total"]-qw["store"]-qw["pos"]-qw["idx"]-qw["term"]-qw["fast"]-qw["fieldnorm"]))
}

// dirSize: the bytes of the files under data/*/<ixGlob>/*/<sub>.
func dirSize(t *testing.T, data, ixGlob, sub string) int64 {
	t.Helper()
	dirs, _ := filepath.Glob(filepath.Join(data, "*", ixGlob, "*", sub))
	var size int64
	for _, d := range dirs {
		filepath.WalkDir(d, func(_ string, e fs.DirEntry, err error) error {
			if err == nil && e.Type().IsRegular() {
				if fi, err := e.Info(); err == nil {
					size += fi.Size()
				}
			}
			return nil
		})
	}
	return size
}

// quickwitIndexConfig: a Quickwit index like brief's files mapping
// (FilesMappings): title, path and body with word positions, url a fast
// keyword. Quickwit stores every field (its doc store, zstd). It has no
// English stemmer: title and body take its default tokenizer.
const quickwitIndexConfig = `version: 0.9
index_id: brief
doc_mapping:
  mode: lenient
  field_mappings:
    - name: title
      type: text
      tokenizer: default
      record: position
    - name: url
      type: text
      tokenizer: raw
      fast: true
    - name: path
      type: text
      tokenizer: default
      record: position
    - name: body
      type: text
      tokenizer: default
      record: position
search_settings:
  default_search_fields: [body]
`

// runQuickwit indexes docs (the sources brief stores, NDJSON) with
// Quickwit in docker: the image BRIEF_QUICKWIT_IMAGE (default
// quickwit/quickwit:latest), which must already be pulled; the test does
// not fetch it. It returns the split's bytes by tantivy component (file
// extension: store the doc store, pos, idx, term, fast, fieldnorm) and
// "total"; or nil and why it was not run.
func runQuickwit(t *testing.T, tmp string, docs []byte, n int) (map[string]int64, string) {
	t.Helper()
	docker, image, why := quickwitImage()
	if why != "" {
		return nil, why
	}
	dir := filepath.Join(tmp, "quickwit")
	qwdata, in := filepath.Join(dir, "qwdata"), filepath.Join(dir, "in")
	for _, d := range []string{qwdata, filepath.Join(in, "split")} {
		if err := os.MkdirAll(d, 0o700); err != nil {
			t.Fatal(err)
		}
	}
	if err := os.WriteFile(filepath.Join(in, "docs.ndjson"), docs, 0o600); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(in, "brief.yaml"), []byte(quickwitIndexConfig), 0o600); err != nil {
		t.Fatal(err)
	}
	// as this user, so the files it writes are this test's to delete
	base := []string{"--user", fmt.Sprintf("%d:%d", os.Getuid(), os.Getgid()),
		"-v", qwdata + ":/quickwit/qwdata", "-v", in + ":/in"}
	qw := func(args ...string) []byte {
		out, err := exec.Command(docker, append(append(append([]string{"run", "--rm"}, base...), image), args...)...).CombinedOutput()
		if err != nil {
			t.Fatalf("quickwit %v: %v\n%s", args, err, out)
		}
		return out
	}

	// creating an index needs a running node: start one, create, stop
	_, stop := startQuickwit(t, docker, image, qwdata)
	stop()

	// ingest locally: one pipeline, one split for a small directory
	out := qw("tool", "local-ingest", "--index", "brief", "--input-path", "/in/docs.ndjson")
	if !bytes.Contains(out, []byte(fmt.Sprintf("Indexed %d documents", n))) {
		t.Fatalf("quickwit did not index the %d documents:\n%s", n, out)
	}
	splits, _ := filepath.Glob(filepath.Join(qwdata, "indexes", "brief", "*.split"))
	if len(splits) != 1 {
		return nil, fmt.Sprintf("quickwit wrote %d splits; want 1", len(splits))
	}
	split := strings.TrimSuffix(filepath.Base(splits[0]), ".split")
	qw("tool", "extract-split", "--index", "brief", "--split", split, "--target-dir", "/in/split")
	sizes := map[string]int64{}
	if fi, err := os.Stat(splits[0]); err == nil {
		sizes["total"] = fi.Size()
	}
	files, _ := os.ReadDir(filepath.Join(in, "split"))
	for _, f := range files {
		if fi, err := f.Info(); err == nil {
			ext := strings.TrimPrefix(filepath.Ext(f.Name()), ".")
			sizes[ext] += fi.Size()
		}
	}
	return sizes, ""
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

// quickwitImage: the docker command and Quickwit's image,
// BRIEF_QUICKWIT_IMAGE (default quickwit/quickwit:latest), which must
// already be pulled (tests do not fetch it); or why there are none.
func quickwitImage() (docker, image, why string) {
	image = os.Getenv("BRIEF_QUICKWIT_IMAGE")
	if image == "" {
		image = "quickwit/quickwit:latest"
	}
	docker, err := exec.LookPath("docker")
	if err != nil {
		return "", "", "no docker"
	}
	if out, err := exec.Command(docker, "image", "inspect", image).CombinedOutput(); err != nil {
		return "", "", fmt.Sprintf("no image %s (docker pull %s): %.200s", image, image, out)
	}
	return docker, image, ""
}

// startQuickwit runs a Quickwit node in docker (as this user, its data
// in qwdata), waits for it to be ready, and creates the index "brief"
// (quickwitIndexConfig). It returns the node's URL and how to stop it
// (also done when the test ends).
func startQuickwit(t *testing.T, docker, image, qwdata string) (url string, stop func()) {
	t.Helper()
	l, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	port := l.Addr().(*net.TCPAddr).Port
	l.Close()
	name := "brief-quickwit-" + randomHex(6)
	run := []string{"run", "-d", "--name", name, "-p", fmt.Sprintf("127.0.0.1:%d:7280", port),
		"--user", fmt.Sprintf("%d:%d", os.Getuid(), os.Getgid()), "-v", qwdata + ":/quickwit/qwdata", image, "run"}
	if out, err := exec.Command(docker, run...).CombinedOutput(); err != nil {
		t.Fatalf("starting quickwit: %v\n%s", err, out)
	}
	stop = func() { exec.Command(docker, "rm", "-f", name).Run() }
	t.Cleanup(stop)
	url = fmt.Sprintf("http://127.0.0.1:%d", port)
	for k := 0; ; k++ {
		if resp, err := http.Get(url + "/health/readyz"); err == nil {
			resp.Body.Close()
			if resp.StatusCode == 200 {
				break
			}
		}
		if k == 600 {
			t.Fatal("quickwit did not become ready")
		}
		time.Sleep(100 * time.Millisecond)
	}
	resp, err := http.Post(url+"/api/v1/indexes", "application/yaml", strings.NewReader(quickwitIndexConfig))
	if err != nil {
		t.Fatal(err)
	}
	out, _ := io.ReadAll(resp.Body)
	resp.Body.Close()
	if resp.StatusCode != 200 {
		t.Fatalf("quickwit: creating the index: %d %s", resp.StatusCode, out)
	}
	return url, stop
}
