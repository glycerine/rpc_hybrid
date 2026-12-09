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
	"path/filepath"
	"strings"
	"sync"
	"time"

	brief "github.com/glycerine/rpc_hybrid/tube/brief_full_text_search"
)

// bulksInFlight: the bulk requests brief index and copyin keep in
// flight (on 20,869 files: 2.3 s at one, 1.0 s at four).
const bulksInFlight = 4

const indexUsage = `usage: brief index|copyin [-url http://host:9200] [-shards N] [-ext .md,.txt] <index> <path>...

brief index keeps each file by its path: the node stores the file's
path, size, mtime and hash, not its text, and reads the file whenever
its document is wanted. The node reads the files itself, at the same
absolute paths, so it must be able to (on another host, they must be
there too: jsync puts them at the same paths on every replica). You
guarantee the files stay where they are, unchanged, for as long as the
index does: a file moved, removed or changed reads back as an error
naming it (search still lists it, without its text) until it is indexed
again or deindexed. brief copyin copies each file's text into the node
instead, which keeps it whatever becomes of the file.

Indexes into <index> (created if it does not exist) every file named,
whatever its type, and every text file under each directory named
(names beginning with . excepted; -ext picks the types). A file or
directory whose name begins with _, and anything under such a directory,
is never indexed, even when named, as with the Go tools. Each file becomes one document (title, url, path, body); its
ID is a hash of its absolute path, so indexing a file again replaces its
document. Binary files and files over 100 MB are skipped. The node's own
document storage (its brief serve -data directory) is never read: a walk
passes over it, and a path named inside it is refused.

flags:
`

// indexCmd runs "brief index <index> <path>...". verbose (brief -v, or
// its own -v) lists each file as it is sent. It says at once what it is
// doing, sends documents in batches while it walks, reports progress
// every few seconds, and prints the reason of every failed document.
func indexCmd(ctx context.Context, args []string, stdout, stderr io.Writer, verbose, byPath bool) int {
	name := "brief copyin"
	walk, query := brief.WalkPathsExcluding, ""
	if byPath {
		name = "brief index"
		walk, query = brief.WalkFilesByPath, "brief_files=true"
	}
	fs := flag.NewFlagSet(name, flag.ContinueOnError)
	fs.SetOutput(stderr)
	base := fs.String("url", envOr("BRIEF_URL", "http://127.0.0.1:9200"), "a node's HTTP API base URL ($BRIEF_URL)")
	shards := fs.Int("shards", 0, "shards of the index if it is created (power of two; 0 = the default)")
	exts := fs.String("ext", "", "comma-separated file extensions indexed under directories (default: common text types)")
	fs.BoolVar(&verbose, "v", verbose, "list each file as it is sent")
	fs.Usage = func() {
		fmt.Fprint(stderr, indexUsage)
		fs.PrintDefaults()
	}
	pos, err := parseInterspersed(fs, args)
	if err != nil {
		return 2
	}
	if len(pos) < 2 {
		fmt.Fprintln(stderr, name+": want an index name and at least one path")
		fs.Usage()
		return 2
	}
	index, paths := pos[0], pos[1:]
	var el []string
	if *exts != "" {
		el = strings.Split(*exts, ",")
	}
	a := &adminClient{base: strings.TrimRight(*base, "/"), http: &http.Client{Timeout: 5 * time.Minute}, stdout: stdout}
	fmt.Fprintf(stderr, name+": indexing %s into %q at %s\n", strings.Join(paths, " "), index, a.base)
	if err := a.ensureIndex(ctx, index, *shards); err != nil {
		fmt.Fprintln(stderr, name+":", err)
		return 1
	}
	var (
		b        docBatcher
		sent     int
		nfail    int
		walked   int
		lastNote = time.Now()
	)
	// bulksInFlight requests are sent at once: the node indexes one
	// batch while the next is read and sent
	var (
		mu      sync.Mutex // sent, nfail, sendErr, stderr's failure lines
		sendErr error
		wg      sync.WaitGroup
		slots   = make(chan struct{}, bulksInFlight)
	)
	send := func(batches [][]byte) error {
		for _, body := range batches {
			mu.Lock()
			err := sendErr
			mu.Unlock()
			if err != nil {
				return err
			}
			slots <- struct{}{}
			wg.Add(1)
			go func() {
				defer func() { <-slots; wg.Done() }()
				n, failed, err := a.bulkItemsQ(ctx, index, query, body)
				mu.Lock()
				defer mu.Unlock()
				if err != nil {
					if sendErr == nil {
						sendErr = err
					}
					return
				}
				for _, f := range failed {
					fmt.Fprintf(stderr, name+": failed: %s\n", f)
				}
				sent += n
				nfail += len(failed)
			}()
		}
		mu.Lock()
		defer mu.Unlock()
		if !verbose && time.Since(lastNote) >= 2*time.Second {
			fmt.Fprintf(stderr, name+": %d files sent so far\n", sent)
			lastNote = time.Now()
		}
		return nil
	}
	exclude, err := a.storageDirs(ctx)
	if err != nil {
		fmt.Fprintln(stderr, name+":", err)
		return 1
	}
	err = walk(paths, el, exclude, func(d brief.WriteReq, path string) error {
		walked++
		if verbose {
			fmt.Fprintf(stderr, name+": %s\n", path)
		}
		if b.add(d) {
			return send(b.batches())
		}
		return nil
	}, func(p, why string) {
		fmt.Fprintf(stderr, name+": skipped %s (%s)\n", p, why)
	})
	if err == nil {
		err = send(b.batches())
	}
	wg.Wait()
	if err == nil {
		err = sendErr
	}
	if err != nil {
		fmt.Fprintln(stderr, name+":", err)
		return 1
	}
	if nfail > 0 {
		fmt.Fprintf(stdout, "indexed %d of %d files from %d path(s) into %s; %d failed\n", sent-nfail, walked, len(paths), index, nfail)
		return 1
	}
	fmt.Fprintf(stdout, "indexed %d files from %d path(s) into %s\n", sent, len(paths), index)
	return 0
}

const deindexUsage = `usage: brief deindex [-url http://host:9200] <index> <path>...

Removes from <index> the documents brief index made for each file named
and for every file under each directory named. Documents are found by
their url (file:// and the absolute path), not on disk, so files and
directories already deleted can still be removed. A path with no
documents under it is reported and is not an error.

flags:
`

// deindexCmd runs "brief deindex <index> <path>...".
func deindexCmd(ctx context.Context, args []string, stdout, stderr io.Writer) int {
	fs := flag.NewFlagSet("brief deindex", flag.ContinueOnError)
	fs.SetOutput(stderr)
	base := fs.String("url", envOr("BRIEF_URL", "http://127.0.0.1:9200"), "a node's HTTP API base URL ($BRIEF_URL)")
	fs.Usage = func() {
		fmt.Fprint(stderr, deindexUsage)
		fs.PrintDefaults()
	}
	pos, err := parseInterspersed(fs, args)
	if err != nil {
		return 2
	}
	if len(pos) < 2 {
		fmt.Fprintln(stderr, "brief deindex: want an index name and at least one path")
		fs.Usage()
		return 2
	}
	index, paths := pos[0], pos[1:]
	// what each path covers: the url of that file, and urls under it
	type target struct {
		path, exact, under string
		n                  int
	}
	targets := make([]*target, len(paths))
	for i, p := range paths {
		abs, err := filepath.Abs(p)
		if err != nil {
			fmt.Fprintln(stderr, "brief deindex:", err)
			return 1
		}
		u := "file://" + abs
		under := u + "/"
		if strings.HasSuffix(u, "/") { // the root directory
			under = u
		}
		targets[i] = &target{path: p, exact: u, under: under}
	}
	a := &adminClient{base: strings.TrimRight(*base, "/"), http: &http.Client{Timeout: 5 * time.Minute}, stdout: stdout}
	var ids []string
	err = a.scanURLs(ctx, index, func(id, u string) {
		hit := false
		for _, t := range targets {
			if u == t.exact || strings.HasPrefix(u, t.under) {
				t.n++
				hit = true
			}
		}
		if hit {
			ids = append(ids, id)
		}
	})
	if err == nil {
		err = a.deleteDocs(ctx, index, ids)
	}
	if err != nil {
		fmt.Fprintln(stderr, "brief deindex:", err)
		return 1
	}
	for _, t := range targets {
		if t.n == 0 {
			fmt.Fprintf(stderr, "brief deindex: no documents in %s for %s\n", index, t.path)
		}
	}
	fmt.Fprintf(stdout, "removed %d documents from %s\n", len(ids), index)
	return 0
}

// scanPageSize is how many documents scanURLs reads per scroll page.
var scanPageSize = 1000

// scanURLs calls f with the ID and url of every document in index, read
// with a scroll through the OpenSearch API (Brief's own API has none).
func (a *adminClient) scanURLs(ctx context.Context, index string, f func(id, url string)) error {
	type page struct {
		ScrollID string `json:"_scroll_id"`
		Hits     struct {
			Hits []struct {
				ID     string `json:"_id"`
				Source struct {
					URL string `json:"url"`
				} `json:"_source"`
			} `json:"hits"`
		} `json:"hits"`
	}
	body := []byte(fmt.Sprintf(`{"size":%d,"_source":["url"],"query":{"match_all":{}}}`, scanPageSize))
	out, err := a.doRoot(ctx, "POST", "/"+url.PathEscape(index)+"/_search?scroll=1m", body, "application/json")
	var id string
	defer func() {
		if id != "" {
			b, _ := json.Marshal(map[string]any{"scroll_id": []string{id}})
			a.doRoot(context.WithoutCancel(ctx), "DELETE", "/_search/scroll", b, "application/json")
		}
	}()
	for {
		if err != nil {
			return err
		}
		var p page
		if err := json.Unmarshal(out, &p); err != nil {
			return fmt.Errorf("bad search reply: %w", err)
		}
		id = p.ScrollID
		if len(p.Hits.Hits) == 0 {
			return nil
		}
		for _, h := range p.Hits.Hits {
			f(h.ID, h.Source.URL)
		}
		if id == "" {
			return fmt.Errorf("search reply has no scroll id")
		}
		b, _ := json.Marshal(map[string]string{"scroll": "1m", "scroll_id": id})
		out, err = a.doRoot(ctx, "POST", "/_search/scroll", b, "application/json")
	}
}

// deleteDocs bulk-deletes ids from index.
func (a *adminClient) deleteDocs(ctx context.Context, index string, ids []string) error {
	saved := a.stdout
	a.stdout = io.Discard
	defer func() { a.stdout = saved }()
	const batch = 500
	for i := 0; i < len(ids); i += batch {
		var b bytes.Buffer
		for _, id := range ids[i:min(i+batch, len(ids))] {
			meta, _ := json.Marshal(map[string]any{"delete": map[string]string{"_id": id}})
			b.Write(meta)
			b.WriteByte('\n')
		}
		if err := a.bulk(ctx, index, b.Bytes()); err != nil {
			return err
		}
	}
	return nil
}
