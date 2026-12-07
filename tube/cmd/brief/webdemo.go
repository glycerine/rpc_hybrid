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
// With -local N (or no -backend) it starts an in-process cluster loaded
// with the sample corpus (or -load dir). ready, if set, receives the page
// URL. It returns the exit code.
func webdemo(ctx context.Context, args []string, stderr io.Writer, ready func(string)) int {
	fs := flag.NewFlagSet("brief webdemo", flag.ContinueOnError)
	fs.SetOutput(stderr)
	listen := fs.String("listen", "127.0.0.1:8080", "address of the demo page")
	backend := fs.String("backend", "", "a Brief node's HTTP API base URL; empty starts a local cluster")
	index := fs.String("index", "", "index to search (default: docs, or files with -load)")
	local := fs.Int("local", 3, "nodes of the local cluster when no -backend is given")
	load := fs.String("load", "", "local cluster: index the text files under this directory instead of the sample corpus")
	data := fs.String("data", "", "local cluster: data directory (empty = memory only)")
	shards := fs.Int("shards", 2, "local cluster: shards of the demo index")
	if err := fs.Parse(args); err != nil {
		return 2
	}
	if err := runWebdemo(ctx, *listen, *backend, *index, *local, *load, *data, *shards, stderr, ready); err != nil && !errors.Is(err, context.Canceled) {
		fmt.Fprintln(stderr, "brief webdemo:", err)
		return 1
	}
	return 0
}

func runWebdemo(ctx context.Context, listen, backend, index string, local int, load, data string, shards int, stderr io.Writer, ready func(string)) error {
	if backend == "" {
		if local <= 0 {
			return errors.New("need -backend or -local N > 0")
		}
		lc, err := brief.StartLocalCluster(ctx, brief.LocalClusterConfig{Nodes: local, DataDir: data, HTTPHost: "127.0.0.1"})
		if err != nil {
			return err
		}
		defer lc.Close()
		lctx, cancel := context.WithTimeout(ctx, 5*time.Minute)
		defer cancel()
		docs, what := brief.SampleDocs(), "the sample corpus (Brief's design documents)"
		if load != "" {
			if docs, err = brief.DocsFromDir(load, nil); err != nil {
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
		storage := "in memory only"
		if data != "" {
			storage = "data under " + data
		}
		fmt.Fprintf(stderr, "brief webdemo: started a %d-node cluster inside this process (in-memory network, no Tube; %s; stops with webdemo), nodes at %s; indexed %d documents from %s into %q\n",
			local, storage, strings.Join(lc.URLs, " "), len(docs), what, index)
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
