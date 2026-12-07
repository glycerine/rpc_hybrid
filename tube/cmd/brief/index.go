package main

import (
	"context"
	"flag"
	"fmt"
	"io"
	"net/http"
	"strings"
	"time"

	brief "github.com/glycerine/rpc_hybrid/tube/brief_full_text_search"
)

const indexUsage = `usage: brief index [-url http://host:9200] [-shards N] [-ext .md,.txt] <index> <path>...

Indexes into <index> (created if it does not exist) every file named,
whatever its type, and every text file under each directory named
(hidden files and directories excepted; -ext picks the types). Each file
becomes one document (title, url, path, body); its ID is a hash of its
absolute path, so indexing a file again replaces its document. Binary
files and files over 4 MB are skipped.

flags:
`

// indexCmd runs "brief index <index> <path>...".
func indexCmd(ctx context.Context, args []string, stdout, stderr io.Writer) int {
	fs := flag.NewFlagSet("brief index", flag.ContinueOnError)
	fs.SetOutput(stderr)
	base := fs.String("url", envOr("BRIEF_URL", "http://127.0.0.1:9200"), "a node's HTTP API base URL ($BRIEF_URL)")
	shards := fs.Int("shards", 0, "shards of the index if it is created (power of two; 0 = the default)")
	exts := fs.String("ext", "", "comma-separated file extensions indexed under directories (default: common text types)")
	fs.Usage = func() {
		fmt.Fprint(stderr, indexUsage)
		fs.PrintDefaults()
	}
	pos, err := parseInterspersed(fs, args)
	if err != nil {
		return 2
	}
	if len(pos) < 2 {
		fmt.Fprintln(stderr, "brief index: want an index name and at least one path")
		fs.Usage()
		return 2
	}
	index, paths := pos[0], pos[1:]
	var el []string
	if *exts != "" {
		el = strings.Split(*exts, ",")
	}
	docs, skipped, err := brief.DocsFromPaths(paths, el)
	if err != nil {
		fmt.Fprintln(stderr, "brief index:", err)
		return 1
	}
	for _, p := range skipped {
		fmt.Fprintf(stderr, "brief index: skipped %s (binary, over 4 MB, or not a regular file)\n", p)
	}
	a := &adminClient{base: strings.TrimRight(*base, "/"), http: &http.Client{Timeout: 5 * time.Minute}, stdout: stdout}
	if err := a.loadDocs(ctx, index, *shards, docs); err != nil {
		fmt.Fprintln(stderr, "brief index:", err)
		return 1
	}
	fmt.Fprintf(stdout, "indexed %d files from %d path(s) into %s\n", len(docs), len(paths), index)
	return 0
}
