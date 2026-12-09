package main

import (
	"bytes"
	"context"
	"encoding/json"
	"flag"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"os"
	"strconv"
	"strings"
	"time"

	brief "github.com/glycerine/rpc_hybrid/tube/brief_full_text_search"
)

const adminUsage = `usage: brief admin [-url http://host:9200] <command> [args]

cluster:
  health | nodes | indices | shards | copysets
  drain <node> | undrain <node>         replace a live node with a spare, or cancel
indexes:
  create <index> [-shards N] [-mapping mappings.json]   (ES mappings)
  delete <index>
documents:
  put <index> <id> <json | @file>
  get <index> <id>
  rm <index> <id>
  bulk <index> <file.ndjson | ->        NDJSON bulk; index is the default _index
  load <index> <dir> [-shards N] [-ext .md,.txt]   index every text file under dir
search:
  search <index> <query string> [-size N] [-from N]
`

type adminClient struct {
	base   string
	http   *http.Client
	stdout io.Writer
}

// parseInterspersed lets flags follow positional arguments.
func parseInterspersed(fs *flag.FlagSet, args []string) ([]string, error) {
	var pos []string
	for {
		if err := fs.Parse(args); err != nil {
			return nil, err
		}
		if fs.NArg() == 0 {
			return pos, nil
		}
		pos = append(pos, fs.Arg(0))
		args = fs.Args()[1:]
	}
}

func adminCmd(ctx context.Context, args []string, stdin io.Reader, stdout, stderr io.Writer) int {
	fs := flag.NewFlagSet("brief admin", flag.ContinueOnError)
	fs.SetOutput(stderr)
	base := fs.String("url", envOr("BRIEF_URL", "http://127.0.0.1:9200"), "a node's HTTP API base URL ($BRIEF_URL)")
	shards := fs.Int("shards", 0, "shards for create/load (power of two)")
	mappingFile := fs.String("mapping", "", "create: a JSON file of the index's ES mappings")
	size := fs.Int("size", 10, "search: hits to return")
	from := fs.Int("from", 0, "search: offset of the first hit")
	exts := fs.String("ext", "", "load: comma-separated file extensions (default: common text types)")
	fs.Usage = func() { fmt.Fprint(stderr, adminUsage) }
	pos, err := parseInterspersed(fs, args)
	if err != nil {
		return 2
	}
	if len(pos) == 0 {
		fmt.Fprint(stderr, adminUsage)
		return 2
	}
	a := &adminClient{base: strings.TrimRight(*base, "/"), http: &http.Client{Timeout: 5 * time.Minute}, stdout: stdout}
	need := func(n int) bool {
		if len(pos) != n+1 {
			fmt.Fprintf(stderr, "brief admin %s: want %d argument(s)\n\n%s", pos[0], n, adminUsage)
			return false
		}
		return true
	}
	switch pos[0] {
	case "health":
		err = a.show(ctx, "GET", "/_cluster/health", nil)
	case "nodes", "indices", "shards":
		err = a.show(ctx, "GET", "/_cat/"+pos[0]+"?format=json", nil)
	case "copysets": // Brief's own: no place in the OpenSearch API
		err = a.show(ctx, "GET", brief.NativePrefix+"/_cat/copysets", nil)
	case "create":
		if !need(1) {
			return 2
		}
		settings := map[string]any{}
		if *shards > 0 {
			settings["index.number_of_shards"] = *shards
		}
		body := map[string]any{"settings": settings}
		if *mappingFile != "" {
			m, rerr := os.ReadFile(*mappingFile)
			if rerr != nil {
				fmt.Fprintln(stderr, "brief admin:", rerr)
				return 1
			}
			body["mappings"] = json.RawMessage(m)
		}
		b, _ := json.Marshal(body)
		err = a.show(ctx, "PUT", "/"+url.PathEscape(pos[1]), b)
	case "drain", "undrain":
		if !need(1) {
			return 2
		}
		m := "POST"
		if pos[0] == "undrain" {
			m = "DELETE"
		}
		err = a.show(ctx, m, "/_brief/drain/"+url.PathEscape(pos[1]), nil)
	case "delete":
		if !need(1) {
			return 2
		}
		err = a.show(ctx, "DELETE", "/"+url.PathEscape(pos[1]), nil)
	case "put":
		if !need(3) {
			return 2
		}
		doc := []byte(pos[3])
		if strings.HasPrefix(pos[3], "@") {
			if err = a.outsideStorage(ctx, pos[3][1:]); err != nil {
				break
			}
			if doc, err = os.ReadFile(pos[3][1:]); err != nil {
				break
			}
		}
		err = a.show(ctx, "PUT", docPath(pos[1], pos[2]), doc)
	case "get":
		if !need(2) {
			return 2
		}
		err = a.show(ctx, "GET", docPath(pos[1], pos[2]), nil)
	case "rm":
		if !need(2) {
			return 2
		}
		err = a.show(ctx, "DELETE", docPath(pos[1], pos[2]), nil)
	case "search":
		if !need(2) {
			return 2
		}
		q := url.Values{"q": {pos[2]}, "size": {strconv.Itoa(*size)}, "from": {strconv.Itoa(*from)}}
		err = a.show(ctx, "GET", "/"+url.PathEscape(pos[1])+"/_search?"+q.Encode(), nil)
	case "bulk":
		if !need(2) {
			return 2
		}
		var r io.Reader = stdin
		if pos[2] != "-" {
			if err = a.outsideStorage(ctx, pos[2]); err != nil {
				break
			}
			f, oerr := os.Open(pos[2])
			if oerr != nil {
				err = oerr
				break
			}
			defer f.Close()
			r = f
		}
		body, rerr := io.ReadAll(r)
		if rerr != nil {
			err = rerr
			break
		}
		err = a.bulk(ctx, pos[1], body)
	case "load":
		if !need(2) {
			return 2
		}
		err = a.load(ctx, pos[1], pos[2], *shards, *exts, stderr)
	default:
		fmt.Fprintf(stderr, "brief admin: unknown command %q\n\n%s", pos[0], adminUsage)
		return 2
	}
	if err != nil {
		fmt.Fprintln(stderr, "brief admin:", err)
		return 1
	}
	return 0
}

func envOr(k, def string) string {
	if v := os.Getenv(k); v != "" {
		return v
	}
	return def
}

func docPath(index, id string) string {
	return "/" + url.PathEscape(index) + "/_doc/" + url.PathEscape(id)
}

// do sends a request; a non-2xx status is an error carrying the reply.
// The commands use the OpenSearch API at the root; Brief's own API, under
// /_brief, serves only what that has no place for (data_dir, drain).
func (a *adminClient) do(ctx context.Context, method, path string, body []byte, ctype string) ([]byte, error) {
	return a.doRoot(ctx, method, path, body, ctype)
}

// storageDirs asks the node where it stores documents (its configured
// data directory, data_dir at /_brief/), so ingest can keep out of it.
// A node keeping everything in memory reports none.
func (a *adminClient) storageDirs(ctx context.Context) ([]string, error) {
	out, err := a.do(ctx, "GET", brief.NativePrefix+"/", nil, "")
	if err != nil {
		return nil, fmt.Errorf("asking the node for its data directory: %w", err)
	}
	var root struct {
		DataDir string `json:"data_dir"`
	}
	if err := json.Unmarshal(out, &root); err != nil {
		return nil, fmt.Errorf("asking the node for its data directory: %w", err)
	}
	if root.DataDir == "" {
		return nil, nil
	}
	return []string{root.DataDir}, nil
}

// outsideStorage refuses a file inside the node's own document storage,
// and one never indexed for a _ name in its path.
func (a *adminClient) outsideStorage(ctx context.Context, path string) error {
	if brief.UnderscoreNamed(path) {
		return fmt.Errorf("%s %s", path, brief.UnderscoreReason)
	}
	ex, err := a.storageDirs(ctx)
	if err != nil {
		return err
	}
	return brief.CheckOutside(path, ex)
}

// doRoot sends a request to path as given.
func (a *adminClient) doRoot(ctx context.Context, method, path string, body []byte, ctype string) ([]byte, error) {
	req, err := http.NewRequestWithContext(ctx, method, a.base+path, bytes.NewReader(body))
	if err != nil {
		return nil, err
	}
	if body != nil {
		req.Header.Set("Content-Type", ctype)
	}
	resp, err := a.http.Do(req)
	if err != nil {
		return nil, err
	}
	defer resp.Body.Close()
	out, err := io.ReadAll(resp.Body)
	if err != nil {
		return nil, err
	}
	if resp.StatusCode/100 != 2 {
		var e struct {
			Error struct{ Type, Reason string } `json:"error"`
		}
		if json.Unmarshal(out, &e) == nil && e.Error.Reason != "" {
			return out, fmt.Errorf("%s %s: %d %s: %s", method, path, resp.StatusCode, e.Error.Type, e.Error.Reason)
		}
		return out, fmt.Errorf("%s %s: %d %s", method, path, resp.StatusCode, bytes.TrimSpace(out))
	}
	return out, nil
}

// show prints the reply as indented JSON.
func (a *adminClient) show(ctx context.Context, method, path string, body []byte) error {
	out, err := a.do(ctx, method, path, body, "application/json")
	if err != nil {
		return err
	}
	var v any
	if json.Unmarshal(out, &v) != nil {
		_, err = a.stdout.Write(out)
		return err
	}
	b, _ := json.MarshalIndent(v, "", "  ")
	fmt.Fprintf(a.stdout, "%s\n", b)
	return nil
}

func (a *adminClient) bulk(ctx context.Context, index string, ndjson []byte) error {
	n, failed, err := a.bulkItems(ctx, index, ndjson)
	if err != nil {
		return err
	}
	for _, f := range failed {
		fmt.Fprintf(a.stdout, "error: %s\n", f)
	}
	fmt.Fprintf(a.stdout, "%d items, %d errors\n", n, len(failed))
	if len(failed) > 0 {
		return fmt.Errorf("%d of %d bulk items failed", len(failed), n)
	}
	return nil
}

// bulkItems sends one bulk request and returns how many items it held
// and a line per failed item: its op, id, status and error (type and
// reason). err is for the request as a whole.
func (a *adminClient) bulkItems(ctx context.Context, index string, ndjson []byte) (n int, failed []string, err error) {
	return a.bulkItemsQ(ctx, index, "", ndjson)
}

// bulkItemsQ is bulkItems with a query string (without its "?").
func (a *adminClient) bulkItemsQ(ctx context.Context, index, query string, ndjson []byte) (n int, failed []string, err error) {
	path := "/" + url.PathEscape(index) + "/_bulk"
	if query != "" {
		path += "?" + query
	}
	out, err := a.do(ctx, "POST", path, ndjson, "application/x-ndjson")
	if err != nil {
		return 0, nil, err
	}
	var r struct {
		Errors bool                        `json:"errors"`
		Items  []map[string]map[string]any `json:"items"`
	}
	if err := json.Unmarshal(out, &r); err != nil {
		return 0, nil, err
	}
	for _, it := range r.Items {
		for op, res := range it {
			st, _ := res["status"].(float64)
			if st >= 300 && !(op == "delete" && st == 404) {
				failed = append(failed, fmt.Sprintf("%s %v: %d %s", op, res["_id"], int(st), itemError(res["error"])))
			}
		}
	}
	return len(r.Items), failed, nil
}

// itemError renders a bulk item's error: "type: reason" for an object,
// the text itself for a string.
func itemError(e any) string {
	switch v := e.(type) {
	case string:
		return v
	case map[string]any:
		t, _ := v["type"].(string)
		r, _ := v["reason"].(string)
		if t != "" && r != "" {
			return t + ": " + r
		}
		if r != "" {
			return r
		}
	}
	b, _ := json.Marshal(e)
	return string(b)
}

// load indexes the text files under dir, creating the index if needed.
func (a *adminClient) load(ctx context.Context, index, dir string, shards int, exts string, errw io.Writer) error {
	var el []string
	if exts != "" {
		el = strings.Split(exts, ",")
	}
	ex, err := a.storageDirs(ctx)
	if err != nil {
		return err
	}
	docs, err := brief.DocsFromDirExcluding(dir, el, ex)
	if err != nil {
		return err
	}
	if err := a.loadDocs(ctx, index, shards, docs, errw); err != nil {
		return err
	}
	fmt.Fprintf(a.stdout, "loaded %d files from %s into %s\n", len(docs), dir, index)
	return nil
}

// loadDocs creates index if it does not exist (with shards shards, 0 for
// the default) and bulk-indexes docs into it, writing each failed item's
// reason to errw. It fails if any item did.
func (a *adminClient) loadDocs(ctx context.Context, index string, shards int, docs []brief.WriteReq, errw io.Writer) error {
	if err := a.ensureIndex(ctx, index, shards); err != nil {
		return err
	}
	var b docBatcher
	for _, d := range docs {
		b.add(d)
	}
	nfail := 0
	for _, batch := range b.batches() {
		_, failed, err := a.bulkItems(ctx, index, batch)
		if err != nil {
			return err
		}
		for _, f := range failed {
			fmt.Fprintf(errw, "brief: failed: %s\n", f)
		}
		nfail += len(failed)
	}
	if nfail > 0 {
		return fmt.Errorf("%d of %d documents failed", nfail, len(docs))
	}
	return nil
}

// ensureIndex creates index, an index of files (brief.FilesMappings),
// unless it exists.
func (a *adminClient) ensureIndex(ctx context.Context, index string, shards int) error {
	body := brief.FilesIndexBody(shards)
	if _, err := a.do(ctx, "PUT", "/"+url.PathEscape(index), body, "application/json"); err != nil && !strings.Contains(err.Error(), "already_exists") {
		return err
	}
	return nil
}

// docBatcher packs documents into bulk bodies of at most batchDocs
// documents or about batchBytes bytes, well under the ES API's body
// limit (ESConfig.MaxBody).
type docBatcher struct {
	cur  bytes.Buffer
	n    int
	held int // bytes the node holds for the batch: files kept by path count their size
	done [][]byte
}

const (
	batchDocs  = 200
	batchBytes = 16 << 20
)

// add appends d and reports whether a batch is now full. A document that
// would take a non-empty batch past batchBytes starts a batch of its
// own, so a large file travels alone.
func (b *docBatcher) add(d brief.WriteReq) bool {
	meta, _ := json.Marshal(map[string]any{"index": map[string]string{"_id": d.ID}})
	src := d.Source
	size := len(src) // what the node holds for it
	if src == nil && d.Ref != nil {
		src = brief.FileRefLine(d.Ref) // kept by path: _bulk?brief_files=true
		size = len(src) + int(d.Ref.Size)
	}
	full := false
	if b.n > 0 && b.held+len(meta)+size+2 > batchBytes {
		b.done = append(b.done, bytes.Clone(b.cur.Bytes()))
		b.cur.Reset()
		b.n, b.held = 0, 0
		full = true
	}
	b.cur.Write(meta)
	b.cur.WriteByte('\n')
	b.cur.Write(src)
	b.cur.WriteByte('\n')
	b.n++
	b.held += len(meta) + size + 2
	if b.n >= batchDocs || b.held >= batchBytes {
		b.done = append(b.done, bytes.Clone(b.cur.Bytes()))
		b.cur.Reset()
		b.n, b.held = 0, 0
		return true
	}
	return full
}

// batches returns the full batches and the partial one, and empties b.
func (b *docBatcher) batches() [][]byte {
	out := b.done
	if b.n > 0 {
		out = append(out, bytes.Clone(b.cur.Bytes()))
	}
	b.done, b.n, b.held = nil, 0, 0
	b.cur.Reset()
	return out
}
