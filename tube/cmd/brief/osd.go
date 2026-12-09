package main

import (
	"context"
	"errors"
	"flag"
	"fmt"
	"io"
	"net/http"
	"time"

	brief "github.com/glycerine/rpc_hybrid/tube/brief_full_text_search"
)

// osdCmd runs "brief osd": OpenSearch-Dashboards pointed at a Brief node,
// with none of node's or javascript's intricacies. By default OSD comes
// from the official docker image (pulled the first time) and talks to
// the node at -backend (http://localhost:9200, where brief serve
// listens); -memonly starts a node in this process, in memory, instead;
// -home runs a local OSD installation (a distribution, or a bootstrapped
// source checkout) with node instead of docker. It prints OSD's URL once
// OSD is ready and runs until interrupted. ready, if set, receives the
// URL. It returns the exit code.
func osdCmd(ctx context.Context, args []string, stdout, stderr io.Writer, ready func(string)) int {
	fs := flag.NewFlagSet("brief osd", flag.ContinueOnError)
	fs.SetOutput(stderr)
	backend := fs.String("backend", DefaultWebdemoBackend, "the Brief node's HTTP API base URL (not with -memonly)")
	memOnly := fs.Bool("memonly", false, "start one Brief node in this process, in memory (nothing on disk), for OSD instead of -backend")
	listen := fs.String("listen", "127.0.0.1:5601", "host:port OpenSearch-Dashboards serves its UI on")
	home := fs.String("home", "", "a local OpenSearch-Dashboards installation to run with node instead of docker: a distribution (bin/opensearch-dashboards) or a bootstrapped source checkout")
	image := fs.String("image", brief.DefaultOSDImage, "the OpenSearch-Dashboards docker image (without -home)")
	noPull := fs.Bool("no-pull", false, "do not pull the docker image when missing")
	core := fs.Bool("core", false, "run OpenSearch-Dashboards without its bundled plugins (the docker image only)")
	verbose := fs.Bool("log", false, "show OpenSearch-Dashboards' log")
	wait := fs.Duration("wait", 10*time.Minute, "how long to wait for OpenSearch-Dashboards to be ready")
	if err := fs.Parse(args); err != nil {
		return 2
	}
	if fs.NArg() > 0 {
		fmt.Fprintf(stderr, "brief osd: unexpected arguments %q\n", fs.Args())
		return 2
	}
	backendSet := false
	fs.Visit(func(f *flag.Flag) { backendSet = backendSet || f.Name == "backend" })
	if *memOnly && backendSet {
		fmt.Fprintln(stderr, "brief osd: give -memonly (start a node) or -backend URL (use a running node), not both")
		return 2
	}
	if *memOnly {
		lc, err := brief.StartLocalCluster(ctx, brief.LocalClusterConfig{Nodes: 1, HTTPHost: "127.0.0.1"})
		if err != nil {
			fmt.Fprintln(stderr, "brief osd:", err)
			return 1
		}
		defer lc.Close()
		*backend = lc.URLs[0]
		fmt.Fprintf(stderr, "brief osd: started an in-memory Brief node at %s\n", *backend)
	} else if err := pingBrief(ctx, *backend); err != nil {
		fmt.Fprintf(stderr, "brief osd: no Brief node answers at %s (%v): start one with brief serve, or give -backend, or use -memonly\n", *backend, err)
		return 1
	}
	log := io.Writer(io.Discard)
	if *verbose {
		log = stderr
	}
	o, err := brief.StartOSD(ctx, brief.OSDConfig{Backend: *backend, Listen: *listen, Home: *home,
		Image: *image, Pull: !*noPull, Core: *core, Log: log})
	if err != nil {
		fmt.Fprintln(stderr, err)
		return 1
	}
	defer o.Stop()
	fmt.Fprintf(stderr, "brief osd: starting OpenSearch-Dashboards for %s (about a minute; -log shows its log)\n", *backend)
	wctx, cancel := context.WithTimeout(ctx, *wait)
	st, err := o.WaitReady(wctx)
	cancel()
	if err != nil {
		if ctx.Err() != nil {
			return 0
		}
		fmt.Fprintln(stderr, err)
		if st != nil {
			for id, s := range st.NotGreen {
				fmt.Fprintf(stderr, "  %s: %s\n", id, s)
			}
		}
		return 1
	}
	fmt.Fprintf(stdout, "OpenSearch-Dashboards is ready at %s (Ctrl-C stops it)\n", o.URL)
	if ready != nil {
		ready(o.URL)
	}
	select {
	case <-ctx.Done():
		return 0
	case <-o.Done():
		fmt.Fprintln(stderr, "brief osd: OpenSearch-Dashboards ended")
		return 1
	}
}

// pingBrief checks a node answers at backend.
func pingBrief(ctx context.Context, backend string) error {
	ctx, cancel := context.WithTimeout(ctx, 5*time.Second)
	defer cancel()
	req, err := http.NewRequestWithContext(ctx, "GET", backend+"/", nil)
	if err != nil {
		return err
	}
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		return err
	}
	resp.Body.Close()
	if resp.StatusCode != 200 {
		return errors.New(resp.Status)
	}
	return nil
}
