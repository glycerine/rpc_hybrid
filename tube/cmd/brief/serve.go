package main

import (
	"context"
	"crypto/tls"
	"errors"
	"flag"
	"fmt"
	"io"
	"io/fs"
	"net"
	"net/http"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"time"

	"github.com/glycerine/rpc_hybrid/tube"
	brief "github.com/glycerine/rpc_hybrid/tube/brief_full_text_search"
)

type serveOpts struct {
	storeFormat           int
	memOnly               bool // one node in this process, in memory: no Tube, no disk (tests, demos)
	dataDir               string
	openSearchApiAddr     string
	configName            string
	tubeName              string
	dataPlaneRpcAddr      string
	failureDomain         string // rack, zone, host
	tableSpacePrefix      string // "brief-"
	replicas              int
	shards                int
	sample                bool
	loadFilesIndexFromDir string
	securityPath          string
	tlsCert, tlsKey       string
	tls                   *tls.Config
	es                    brief.ESConfig
}

// serve runs "brief serve". ready, if set, receives the HTTP base URLs once
// the node(s) serve requests. It returns the exit code.
func serve(ctx context.Context, args []string, stderr io.Writer, ready func([]string)) int {
	fs := flag.NewFlagSet("brief serve", flag.ContinueOnError)
	fs.SetOutput(stderr)
	var o serveOpts
	fs.IntVar(&o.storeFormat, "store-format", 0, "record format shards write: 0 the newest; 1 the inline format of binaries from before store-once, so that a rolling upgrade can still be rolled back (switch to 0 once every node runs this binary)")
	fs.BoolVar(&o.memOnly, "memonly", false, "run one node in this process, in memory: no Tube, nothing on disk, every document gone when it stops (tests and demos)")
	fs.StringVar(&o.dataDir, "data", "", "directory of the Brief data, each shard's documents and bleve index, kept across restarts until \"brief wipe\" (default: $XDG_DATA_HOME/_brief-full-text-search, else ~/.local/share/_brief-full-text-search; either may be a symlink to a directory)")
	fs.StringVar(&o.openSearchApiAddr, "http", "127.0.0.1:9200", "HTTP listen address: the OpenSearch API at / (Elasticsearch clients get its Elasticsearch dialect), Brief's own API under /_brief/")
	fs.StringVar(&o.configName, "config", "brief", "config name: brief serve reads <name>.default.config in ~/.config/tube for its Tube client settings (not where its Brief data goes: that is -data)")
	fs.StringVar(&o.tubeName, "name", "", "this node's Tube member name, which is its Brief node id (tube mode; default: the name kept in -data from its first start, else a fresh random one each start)")
	fs.StringVar(&o.dataPlaneRpcAddr, "rpc", "", "data-plane rpc_hybrid listen address (tube mode; default: the Tube host, any port)")
	fs.StringVar(&o.failureDomain, "domain", "", "failure domain of this node: rack, zone, host (tube mode)")
	fs.StringVar(&o.tableSpacePrefix, "prefix", "brief-", "Tube table prefix and membership tablespace (tube mode)")
	fs.IntVar(&o.replicas, "replicas", 1, "copyset size, i.e. replicas per shard: each shard is kept on this many nodes, in distinct failure domains (tube mode; 1 lets a single node serve)")
	fs.BoolVar(&o.sample, "sample", false, "index the built-in sample corpus into index \"docs\" (-memonly)")
	fs.StringVar(&o.loadFilesIndexFromDir, "load", "", "index the text files under this directory into index \"files\" (-memonly)")
	fs.IntVar(&o.shards, "shards", 2, "shards for -sample/-load indexes")
	fs.StringVar(&o.securityPath, "security", "", "turn on the Security plugin (HTTP Basic auth, /_plugins/_security, roles): JSON bootstrap file with admin_password and/or internalusers, roles, rolesmapping, actiongroups, tenants; add -tls-cert and -tls-key for HTTPS")
	fs.StringVar(&o.tlsCert, "tls-cert", "", "serve the HTTP API over TLS with this PEM certificate (chain); needs -tls-key")
	fs.StringVar(&o.tlsKey, "tls-key", "", "the PEM private key of -tls-cert")
	if err := fs.Parse(args); err != nil {
		return 2
	}
	if o.securityPath != "" {
		sc, err := brief.LoadSecurityConfig(o.securityPath)
		if err != nil {
			fmt.Fprintln(stderr, "brief serve: -security:", err)
			return 2
		}
		o.es.Security = sc
	}
	if (o.tlsCert == "") != (o.tlsKey == "") {
		fmt.Fprintln(stderr, "brief serve: -tls-cert and -tls-key go together")
		return 2
	}
	if o.tlsCert != "" {
		tc, err := brief.LoadTLSConfig(o.tlsCert, o.tlsKey)
		if err != nil {
			fmt.Fprintln(stderr, "brief serve: -tls-cert/-tls-key:", err)
			return 2
		}
		o.tls = tc
	}
	if o.replicas < 1 {
		fmt.Fprintln(stderr, "brief serve: -replicas must be >= 1")
		return 2
	}
	if o.memOnly && o.dataDir != "" {
		fmt.Fprintln(stderr, "brief serve: -memonly keeps nothing on disk; -data is for a Tube node")
		return 2
	}
	var err error
	if o.memOnly {
		err = serveMemOnly(ctx, o, stderr, ready)
	} else {
		err = serveTube(ctx, o, stderr, ready)
	}
	if err != nil && !errors.Is(err, context.Canceled) {
		fmt.Fprintln(stderr, "brief serve:", err)
		return 1
	}
	return 0
}

// serveMemOnly runs one node in this process, in memory (-memonly).
func serveMemOnly(ctx context.Context, o serveOpts, stderr io.Writer, ready func([]string)) error {
	host, port, err := splitHostPort(o.openSearchApiAddr)
	if err != nil {
		return err
	}
	lc, err := brief.StartLocalCluster(ctx, brief.LocalClusterConfig{Nodes: 1, HTTPHost: host, HTTPPort: port, ES: o.es, TLS: o.tls})
	if err != nil {
		return err
	}
	defer lc.Close()
	if err := loadLocal(ctx, lc, o, stderr); err != nil {
		return err
	}
	for i, u := range lc.URLs {
		fmt.Fprintf(stderr, "brief: node n%d serving %s\n", i, u)
	}
	if ready != nil {
		ready(lc.URLs)
	}
	<-ctx.Done()
	return nil
}

func loadLocal(ctx context.Context, lc *brief.LocalCluster, o serveOpts, stderr io.Writer) error {
	lctx, cancel := context.WithTimeout(ctx, 5*time.Minute)
	defer cancel()
	if o.sample {
		docs := brief.SampleDocs()
		if err := lc.LoadDocs(lctx, "docs", o.shards, docs); err != nil {
			return err
		}
		fmt.Fprintf(stderr, "brief: indexed %d sample documents into \"docs\"\n", len(docs))
	}
	if o.loadFilesIndexFromDir != "" {
		docs, err := brief.DocsFromDirExcluding(o.loadFilesIndexFromDir, nil, []string{o.dataDir})
		if err != nil {
			return err
		}
		if err := lc.LoadDocs(lctx, "files", o.shards, docs); err != nil {
			return err
		}
		fmt.Fprintf(stderr, "brief: indexed %d files from %s into \"files\"\n", len(docs), o.loadFilesIndexFromDir)
	}
	return nil
}

func splitHostPort(addr string) (string, int, error) {
	host, ps, err := net.SplitHostPort(addr)
	if err != nil {
		return "", 0, fmt.Errorf("bad address %q: %w", addr, err)
	}
	port, err := strconv.Atoi(ps)
	if err != nil {
		return "", 0, fmt.Errorf("bad port in %q", addr)
	}
	if host == "" {
		host = "0.0.0.0"
	}
	return host, port, nil
}

// serveTube runs one production node: Tube for membership and the control
// plane, rpc_hybrid for the data plane, HTTP for clients.
func serveTube(ctx context.Context, o serveOpts, stderr io.Writer, ready func([]string)) error {
	// With no config of our own yet, start from the cluster's client
	// config, tup.default.config, if there is one.
	if path, created, derr := tube.DeriveClientConfigFromTup(o.configName); derr != nil {
		fmt.Fprintf(stderr, "brief serve: could not make %s from %s: %v\n", path, tube.DefaultTupConfig, derr)
	} else if created {
		fmt.Fprintf(stderr, "brief serve: made %s from %s (ConfigName %q)\n", path, tube.DefaultTupConfig, o.configName)
	}
	cfg, err := loadTubeConfig(o.configName)
	if err != nil {
		return fmt.Errorf("loading config %s.default.config: %w", o.configName, err)
	}
	// the Brief data: each shard's documents and bleve index
	if o.dataDir, err = briefDataDirPath(o.dataDir); err != nil {
		return err
	}
	if err := os.MkdirAll(o.dataDir, 0o700); err != nil {
		return err
	}
	unlock, err := lockDataDir(o.dataDir)
	if err != nil {
		return err
	}
	defer unlock()
	fmt.Fprintf(stderr, "brief serve: Brief data (documents and bleve indexes) in %s\n", o.dataDir)
	if o.tubeName != "" {
		cfg.MyName = o.tubeName
	} else if cfg.MyName, err = nodeName(o.dataDir, cfg.MyName); err != nil {
		return fmt.Errorf("node name in -data %s: %w", o.dataDir, err)
	}
	if cfg.ClockDriftBound <= 0 {
		cfg.ClockDriftBound = 500 * time.Millisecond
	}
	member := tube.NewRMember(strings.TrimSuffix(o.tableSpacePrefix, "-"), cfg)
	if err := member.StartAndWait(); err != nil {
		return err
	}
	defer func() {
		member.Czar.Halt.RequestStop()
		<-member.Czar.Halt.Done.Chan
	}()
	cp := brief.NewTubeControlPlane(member.TubeClient(), o.tableSpacePrefix)
	mem := brief.NewTubeMembership(member)
	defer mem.Close()

	rpcAddr := o.dataPlaneRpcAddr
	if rpcAddr == "" {
		rpcAddr = net.JoinHostPort(member.AdvertisedHost(), "0")
	}
	tr, addr, err := brief.ListenRPCTransport(cfg.MyName, rpcAddr, cfg.RpcCfg)
	if err != nil {
		return err
	}
	files, err := brief.NewRPCFileSync(tr)
	if err != nil {
		tr.Close()
		return err
	}
	adv := addr.String()
	if h, p, err := net.SplitHostPort(adv); err == nil && (h == "0.0.0.0" || h == "::") {
		adv = net.JoinHostPort(member.AdvertisedHost(), p)
	}
	ln, httpURL, err := brief.ListenHTTP(o.openSearchApiAddr, o.tls)
	if err != nil {
		tr.Close()
		return err
	}
	node, err := brief.StartNode(ctx, brief.NodeConfig{
		Info: brief.NodeInfo{ID: cfg.MyName, Addr: adv, HTTP: httpURL, Domain: o.failureDomain},
		CP:   cp, Transport: tr, Files: files, Membership: mem, DataDir: o.dataDir,
		Planner:     brief.PlannerConfig{R: o.replicas},
		ClockDrift:  cfg.ClockDriftBound,
		StoreFormat: o.storeFormat,
	})
	if err != nil {
		ln.Close()
		tr.Close()
		return err
	}
	defer node.Close()
	srv := &http.Server{Handler: brief.NewHTTPHandlerES(node, o.es), ReadHeaderTimeout: 10 * time.Second}
	go srv.Serve(ln)
	defer func() {
		sctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		srv.Shutdown(sctx)
		cancel()
	}()
	fmt.Fprintf(stderr, "brief: node %s serving the OpenSearch API (forked from the Elasticsearch API in 2021; Elasticsearch clients get its Elasticsearch dialect) at %s (Brief API under /_brief/; data plane %s, Tube member of %q)\n", cfg.MyName, httpURL, adv, member.TableSpace)
	go watchPlacement(ctx, node, stderr, 10*time.Second, 5*time.Second)
	if ready != nil {
		ready([]string{httpURL})
	}
	<-ctx.Done()
	return nil
}

// loadTubeConfig loads the Tube client config, turning Tube's validation
// panics (e.g. a missing ConfigName) into errors.
func loadTubeConfig(name string) (cfg *tube.TubeConfig, err error) {
	defer func() {
		if r := recover(); r != nil {
			cfg, err = nil, fmt.Errorf("invalid config: %v", r)
		}
	}()
	return tube.LoadFromDiskTubeConfig(name, false, false, false)
}

// watchPlacement warns on stderr while the cluster cannot place any
// index (see Node.PlacementShortfall), or while a shard has no copy on a
// running node (Node.StrandedShards), and says when that has passed. It
// checks for stranded shards after strandedGrace, as soon as membership
// has had a moment to settle, and for a shortfall after grace, which
// gives joining nodes time; then both every every.
func watchPlacement(ctx context.Context, n *brief.Node, stderr io.Writer, grace, every time.Duration) {
	start := time.Now()
	wait := min(grace, strandedGrace)
	warned := false
	stranded := ""
	for {
		select {
		case <-ctx.Done():
			return
		case <-time.After(wait):
		}
		wait = every
		if time.Since(start) >= grace {
			why := n.PlacementShortfall(ctx)
			switch {
			case why != "" && !warned:
				fmt.Fprintf(stderr, "brief: warning: no index can be placed yet: %s\n", why)
				warned = true
			case why == "" && warned:
				fmt.Fprintln(stderr, "brief: enough nodes have joined: indexes can be placed")
				warned = false
			}
		}
		// shards whose every copy is on a node that is gone, as after a
		// restart under a new name: say so now, not when a client gives up
		switch s := n.StrandedShards(ctx); {
		case s != "" && s != stranded:
			fmt.Fprintf(stderr, "brief: warning: %s. "+
				"Start that node again (brief serve with the data directory whose brief-node-name holds its name); "+
				"if its data is gone, run \"brief wipe\" and index again.\n", s)
			stranded = s
		case s == "" && stranded != "":
			fmt.Fprintln(stderr, "brief: every shard has a copy on a running node again")
			stranded = ""
		}
	}
}

// strandedGrace is how soon after start brief serve looks for shards
// with no copy on a running node.
const strandedGrace = 2 * time.Second

// nodeName is the node's Tube member name, which is its Brief node id.
// With a data directory it is kept there (nodeNameFile): the name Tube
// made up on the first start (fresh) is written, and later starts use it
// again, so the restarted node is the one the cluster placed its shards
// on. A memory-only node (no dataDir) has nothing to come back to and
// takes fresh.
func nodeName(dataDir, fresh string) (string, error) {
	if dataDir == "" {
		return fresh, nil
	}
	p := filepath.Join(dataDir, nodeNameFile)
	b, err := os.ReadFile(p)
	if err == nil {
		if name := strings.TrimSpace(string(b)); name != "" {
			return name, nil
		}
		return "", fmt.Errorf("%s is empty", p)
	}
	if !errors.Is(err, fs.ErrNotExist) {
		return "", err
	}
	if err := os.MkdirAll(dataDir, 0o700); err != nil {
		return "", err
	}
	tmp := p + ".tmp"
	if err := os.WriteFile(tmp, []byte(fresh+"\n"), 0o600); err != nil {
		return "", err
	}
	if err := os.Rename(tmp, p); err != nil {
		return "", err
	}
	return fresh, nil
}

// nodeNameFile holds a node's name in its data directory.
const nodeNameFile = "brief-node-name"

// defaultDataDirPath is where brief serve keeps its Brief data when -data
// names no directory:
// _brief-full-text-search in the XDG data directory, $XDG_DATA_HOME, else
// ~/.local/share. The leading _ (like ~/.local's .) makes brief index,
// which skips such directories, never index Brief's own data.
func defaultDataDirPath() (string, error) {
	base := os.Getenv("XDG_DATA_HOME")
	if base == "" {
		home, err := os.UserHomeDir()
		if err != nil {
			return "", fmt.Errorf("no XDG_DATA_HOME or home directory for the Brief data (give -data): %w", err)
		}
		base = filepath.Join(home, ".local", "share")
	}
	return filepath.Join(base, "_brief-full-text-search"), nil
}

// briefDataDirPath is where brief serve keeps its Brief data (each
// shard's documents and bleve index): -data (flagDir) if given, else
// defaultDataDirPath. The DataDir of its config (brief.default.config)
// plays no part.
func briefDataDirPath(flagDir string) (string, error) {
	if flagDir != "" {
		return flagDir, nil
	}
	return defaultDataDirPath()
}
