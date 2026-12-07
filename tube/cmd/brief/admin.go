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
  create <index> [-shards N] [-mapping file.json]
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
	mappingFile := fs.String("mapping", "", "bleve mapping JSON file for create")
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
	case "nodes", "indices", "shards", "copysets":
		err = a.show(ctx, "GET", "/_cat/"+pos[0], nil)
	case "create":
		if !need(1) {
			return 2
		}
		body := map[string]any{"settings": map[string]any{"shards": *shards}}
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
		err = a.load(ctx, pos[1], pos[2], *shards, *exts)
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
func (a *adminClient) do(ctx context.Context, method, path string, body []byte, ctype string) ([]byte, error) {
	if !strings.HasPrefix(path, brief.NativePrefix+"/") {
		path = brief.NativePrefix + path // the admin commands use Brief's own API
	}
	return a.doRoot(ctx, method, path, body, ctype)
}

// doRoot is do without the /_brief prefix: path is taken as given, so a
// path outside /_brief reaches the OpenSearch API at the root.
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
	out, err := a.do(ctx, "POST", "/"+url.PathEscape(index)+"/_bulk", ndjson, "application/x-ndjson")
	if err != nil {
		return err
	}
	var r struct {
		Errors bool                        `json:"errors"`
		Items  []map[string]map[string]any `json:"items"`
	}
	if err := json.Unmarshal(out, &r); err != nil {
		return err
	}
	nerr := 0
	for _, it := range r.Items {
		for op, res := range it {
			if st, _ := res["status"].(float64); st >= 300 && !(op == "delete" && st == 404) {
				nerr++
				fmt.Fprintf(a.stdout, "error: %s %v: %v\n", op, res["_id"], res["error"])
			}
		}
	}
	fmt.Fprintf(a.stdout, "%d items, %d errors\n", len(r.Items), nerr)
	if nerr > 0 {
		return fmt.Errorf("%d of %d bulk items failed", nerr, len(r.Items))
	}
	return nil
}

// load indexes the text files under dir, creating the index if needed.
func (a *adminClient) load(ctx context.Context, index, dir string, shards int, exts string) error {
	var el []string
	if exts != "" {
		el = strings.Split(exts, ",")
	}
	docs, err := brief.DocsFromDir(dir, el)
	if err != nil {
		return err
	}
	if err := a.loadDocs(ctx, index, shards, docs, io.Discard); err != nil {
		return err
	}
	fmt.Fprintf(a.stdout, "loaded %d files from %s into %s\n", len(docs), dir, index)
	return nil
}

// loadDocs creates index if it does not exist (with shards shards, 0 for
// the default) and bulk-indexes docs into it.
func (a *adminClient) loadDocs(ctx context.Context, index string, shards int, docs []brief.WriteReq, errw io.Writer) error {
	body, _ := json.Marshal(map[string]any{"settings": map[string]any{"shards": shards}})
	if _, err := a.do(ctx, "PUT", "/"+url.PathEscape(index), body, "application/json"); err != nil && !strings.Contains(err.Error(), "already_exists") {
		return err
	}
	saved := a.stdout
	a.stdout = io.Discard
	defer func() { a.stdout = saved }()
	const batch = 200
	for i := 0; i < len(docs); i += batch {
		var b bytes.Buffer
		for _, d := range docs[i:min(i+batch, len(docs))] {
			meta, _ := json.Marshal(map[string]any{"index": map[string]string{"_id": d.ID}})
			b.Write(meta)
			b.WriteByte('\n')
			b.Write(d.Source)
			b.WriteByte('\n')
		}
		if err := a.bulk(ctx, index, b.Bytes()); err != nil {
			return err
		}
	}
	return nil
}
