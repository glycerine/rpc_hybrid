package brief

import (
	"context"
	"crypto/tls"
	"errors"
	"fmt"
	"net"
	"net/http"
	"path/filepath"
	"time"

	rpc "github.com/glycerine/rpc_hybrid"
)

// LocalClusterConfig configures an in-process cluster: N nodes on one
// machine sharing an in-memory network, membership and a control plane
// (file-backed when DataDir is set). It serves "brief serve -memonly" and
// the web demo; production clusters use Tube (cmd/brief serve).
type LocalClusterConfig struct {
	Nodes       int
	DataDir     string // "" = everything in memory
	HTTPHost    string // "" = no HTTP servers
	HTTPPort    int    // first node's port; node i uses HTTPPort+i; 0 = any free port
	Timing      Timing
	KeepOps     int          // ops each shard keeps below its truncation floor (0 = the default)
	SourceCodec string       // how shards compress sources: "zstd:NN" or "s2" ("" zstd:07)
	Replicas    int          // copyset size (0 = min(3, Nodes))
	ES          ESConfig     // the OpenSearch API's configuration (e.g. Security)
	TLS         *tls.Config  // serve HTTPS with it; nil = plain HTTP
	CP          ControlPlane // the control plane to use; nil = a new one (in DataDir, if set)
}

// LocalCluster is a running in-process cluster.
type LocalCluster struct {
	Nodes   []*Node
	URLs    []string // HTTP base URLs, one per node (if HTTPHost was set)
	Net     *MemNetwork
	Members *MemMembership
	CP      ControlPlane
	servers []*http.Server
	fileTrs []*RPCTransport // on disk: each node's loopback jsync server
}

// StartLocalCluster starts the nodes and their HTTP servers.
func StartLocalCluster(ctx context.Context, cfg LocalClusterConfig) (*LocalCluster, error) {
	if cfg.Nodes <= 0 {
		cfg.Nodes = 3
	}
	lc := &LocalCluster{Net: NewMemNetwork(), Members: NewMemMembership()}
	if cfg.CP != nil {
		lc.CP = cfg.CP
	} else if cfg.DataDir != "" {
		cp, err := OpenFileControlPlane(filepath.Join(cfg.DataDir, "control-plane.gp"))
		if err != nil {
			return nil, err
		}
		lc.CP = cp
	} else {
		lc.CP = NewMemControlPlane()
	}
	ok := false
	defer func() {
		if !ok {
			lc.Close()
		}
	}()
	R := min(3, cfg.Nodes)
	if cfg.Replicas > 0 {
		R = cfg.Replicas
	}
	for i := 0; i < cfg.Nodes; i++ {
		id := fmt.Sprintf("n%d", i)
		lc.Members.SetLive(id, true)
		ncfg := NodeConfig{Info: NodeInfo{ID: id, Domain: fmt.Sprintf("rack%d", i%R)}, CP: lc.CP,
			Transport: lc.Net.Endpoint(id), Membership: lc.Members.ForNode(id), Timing: cfg.Timing, KeepOps: cfg.KeepOps, SourceCodec: cfg.SourceCodec,
			Planner: PlannerConfig{R: R, DelayedReplacement: 30 * time.Second},
			Poll:    50 * time.Millisecond, CtlEvery: 100 * time.Millisecond, LeaseDur: 2 * time.Second}
		if cfg.DataDir != "" {
			// on-disk shards are copied as files, by jsync over a
			// loopback rpc_hybrid server; the nodes' other traffic stays
			// on the in-memory network
			ncfg.DataDir = filepath.Join(cfg.DataDir, id)
			ncfg.StorageRoot = cfg.DataDir
			rcfg := rpc.NewConfig()
			rcfg.TCPonly_no_TLS = true
			rcfg.QuietTestMode = true
			tr, addr, err := ListenRPCTransport(id, "127.0.0.1:0", rcfg)
			if err != nil {
				return nil, err
			}
			lc.fileTrs = append(lc.fileTrs, tr)
			files, err := NewRPCFileSync(tr)
			if err != nil {
				return nil, err
			}
			ncfg.Files, ncfg.Info.Addr = files, addr.String()
		}
		if cfg.HTTPHost != "" {
			port := 0
			if cfg.HTTPPort != 0 {
				port = cfg.HTTPPort + i
			}
			ln, u, err := ListenHTTP(net.JoinHostPort(cfg.HTTPHost, fmt.Sprint(port)), cfg.TLS)
			if err != nil {
				return nil, err
			}
			ncfg.Info.HTTP = u
			n, err := StartNode(ctx, ncfg)
			if err != nil {
				ln.Close()
				return nil, err
			}
			lc.Nodes = append(lc.Nodes, n)
			srv := &http.Server{Handler: NewHTTPHandlerES(n, cfg.ES), ReadHeaderTimeout: 10 * time.Second}
			lc.servers = append(lc.servers, srv)
			lc.URLs = append(lc.URLs, ncfg.Info.HTTP)
			go srv.Serve(ln)
			continue
		}
		n, err := StartNode(ctx, ncfg)
		if err != nil {
			return nil, err
		}
		lc.Nodes = append(lc.Nodes, n)
	}
	ok = true
	return lc, nil
}

// LoadDocs creates index (if absent) and indexes docs in batches.
func (lc *LocalCluster) LoadDocs(ctx context.Context, index string, shards int, docs []WriteReq) error {
	n := lc.Nodes[0]
	if err := n.CreateIndex(ctx, IndexSpec{Name: index, Shards: shards}); err != nil && !errors.Is(err, ErrIndexExists) {
		return err
	}
	for i := 0; i < len(docs); i += 500 {
		res, err := n.WriteDocs(ctx, index, docs[i:min(i+500, len(docs))])
		if err != nil {
			return err
		}
		for _, r := range res {
			if r.Status >= 300 {
				return fmt.Errorf("brief: load %s: %s: %s", index, r.ID, r.Error)
			}
		}
	}
	return nil
}

// LoadSample indexes the built-in sample corpus.
func (lc *LocalCluster) LoadSample(ctx context.Context, index string, shards int) error {
	return lc.LoadDocs(ctx, index, shards, SampleDocs())
}

// Close stops the HTTP servers and the nodes. Data on disk stays.
func (lc *LocalCluster) Close() {
	for _, s := range lc.servers {
		ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
		s.Shutdown(ctx)
		cancel()
	}
	for _, n := range lc.Nodes {
		n.Close()
	}
	for _, tr := range lc.fileTrs {
		tr.Close()
	}
}

// ListenHTTP listens on addr for the HTTP API, over TLS when tlsCfg is
// set, and returns the listener and its base URL (http:// or https://).
func ListenHTTP(addr string, tlsCfg *tls.Config) (net.Listener, string, error) {
	ln, err := net.Listen("tcp", addr)
	if err != nil {
		return nil, "", err
	}
	if tlsCfg == nil {
		return ln, "http://" + ln.Addr().String(), nil
	}
	return tls.NewListener(ln, tlsCfg), "https://" + ln.Addr().String(), nil
}

// LoadTLSConfig is the server TLS configuration of a PEM certificate
// (chain) and key; TLS 1.2 at least.
func LoadTLSConfig(certFile, keyFile string) (*tls.Config, error) {
	c, err := tls.LoadX509KeyPair(certFile, keyFile)
	if err != nil {
		return nil, err
	}
	return &tls.Config{Certificates: []tls.Certificate{c}, MinVersion: tls.VersionTLS12}, nil
}
