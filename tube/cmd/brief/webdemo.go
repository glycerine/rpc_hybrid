package main

import (
	"context"
	"errors"
	"flag"
	"fmt"
	"io"
	"net"
	"net/http"
	"strings"
	"time"

	brief "github.com/glycerine/rpc_hybrid/tube/brief_full_text_search"
)

// webdemo runs "brief webdemo": a search-engine style page for an index.
// By default the page searches the node at -backend (http://localhost:9200,
// where brief serve listens). With -memonly it instead starts one node in
// this process, in memory, loaded with the sample corpus (or -load dir).
// ready, if set, receives the page URL. It returns the exit code.
func webdemo(ctx context.Context, args []string, stderr io.Writer, ready func(string)) int {
	fs := flag.NewFlagSet("brief webdemo", flag.ContinueOnError)
	fs.SetOutput(stderr)
	listen := fs.String("listen", "127.0.0.1:8080", "address of the demo page")
	backend := fs.String("backend", DefaultWebdemoBackend, "a Brief node's HTTP API base URL (not with -memonly)")
	index := fs.String("index", "", "index to search (default: docs, or files with -load)")
	memOnly := fs.Bool("memonly", false, "start one node in this process, in memory (no Tube, nothing on disk), and search it instead of -backend")
	load := fs.String("load", "", "-memonly: index the text files under this directory instead of the sample corpus")
	shards := fs.Int("shards", 2, "-memonly: shards of the demo index")
	if err := fs.Parse(args); err != nil {
		return 2
	}
	backendSet := false
	fs.Visit(func(f *flag.Flag) { backendSet = backendSet || f.Name == "backend" })
	switch {
	case *memOnly && backendSet:
		fmt.Fprintln(stderr, "brief webdemo: give -memonly (start a node) or -backend URL (use a running node), not both")
		return 2
	case *memOnly:
		*backend = "" // runWebdemo starts the node
	}
	if err := runWebdemo(ctx, *listen, *backend, *index, *load, *shards, stderr, ready); err != nil && !errors.Is(err, context.Canceled) {
		fmt.Fprintln(stderr, "brief webdemo:", err)
		return 1
	}
	return 0
}

// DefaultWebdemoBackend is where brief webdemo looks for a node: brief
// serve's default HTTP address.
const DefaultWebdemoBackend = "http://localhost:9200"

// runWebdemo serves the page for backend; with no backend it first starts
// one in-memory node in this process to be it.
func runWebdemo(ctx context.Context, listen, backend, index, load string, shards int, stderr io.Writer, ready func(string)) error {
	if backend == "" {
		lc, err := brief.StartLocalCluster(ctx, brief.LocalClusterConfig{Nodes: 1, HTTPHost: "127.0.0.1"})
		if err != nil {
			return err
		}
		defer lc.Close()
		lctx, cancel := context.WithTimeout(ctx, 5*time.Minute)
		defer cancel()
		docs, what := brief.SampleDocs(), "the sample corpus (Brief's design documents)"
		if load != "" {
			if docs, err = brief.DocsFromDirExcluding(load, nil, nil); err != nil {
				return err
			}
			what = "files under " + load
		}
		if index == "" {
			index = "docs"
			if load != "" {
				index = "files"
			}
		}
		if err := lc.LoadDocs(lctx, index, shards, docs); err != nil {
			return err
		}
		fmt.Fprintf(stderr, "brief webdemo: started a 1-node cluster inside this process (no Tube; in memory only; stops with webdemo), node at %s; indexed %d documents from %s into %q\n",
			strings.Join(lc.URLs, " "), len(docs), what, index)
		backend = lc.URLs[0]
	}
	if index == "" {
		index = "docs"
	}
	ln, err := net.Listen("tcp", listen)
	if err != nil {
		return err
	}
	srv := &http.Server{Handler: brief.NewWebDemoHandler(backend, index), ReadHeaderTimeout: 10 * time.Second}
	go srv.Serve(ln)
	defer func() {
		sctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		srv.Shutdown(sctx)
		cancel()
	}()
	u := "http://" + ln.Addr().String()
	fmt.Fprintf(stderr, "brief webdemo: open %s/ (searching index %q via %s)\n", u, index, backend)
	if ready != nil {
		ready(u)
	}
	<-ctx.Done()
	return nil
}
