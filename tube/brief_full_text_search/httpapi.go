package brief

import (
	"context"
	"encoding/json"
	"errors"
	"io"
	"net/http"
	"strings"
	"time"
)

// MaxHTTPBody bounds request bodies (bulk included): room for a
// MaxFileDocBytes file once JSON-encoded, with the rest of its batch.
const MaxHTTPBody = 256 << 20

// NativePrefix is where Brief's own HTTP API lives on the shared listener.
const NativePrefix = "/_brief"

// NewHTTPHandler is a node's HTTP API: the REST API both dialects share
// (OpenSearch's and Elasticsearch's; DETAILED_DESIGN §20) at the root,
// always on, and Brief's own API
// (cluster views and admin) under /_brief/.
func NewHTTPHandler(n *Node) http.Handler { return NewHTTPHandlerES(n, ESConfig{}) }

// NewHTTPHandlerES is NewHTTPHandler with the REST API configured;
// with security on, the native API needs an authenticated user with
// cluster-wide rights too.
func NewHTTPHandlerES(n *Node, cfg ESConfig) http.Handler {
	es := NewESHandler(n, cfg)
	sec := es.(*esAPI).sec
	native := NewNativeHandler(n)
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		p := r.URL.Path
		if p == NativePrefix || strings.HasPrefix(p, NativePrefix+"/") {
			if sec != nil && !sec.nativeGate(w, r) {
				return
			}
			if !strings.HasPrefix(p, NativePrefix+"/drain/") {
				r2 := r.Clone(r.Context())
				r2.URL.Path = strings.TrimPrefix(p, NativePrefix)
				// keep escapes such as %2F in a doc id: {id} matches the unescaped segment
				r2.URL.RawPath = ""
				if r.URL.RawPath != "" {
					r2.URL.RawPath = strings.TrimPrefix(r.URL.RawPath, NativePrefix)
				}
				if r2.URL.Path == "" {
					r2.URL.Path = "/"
				}
				r = r2
			}
			native.ServeHTTP(w, r)
			return
		}
		es.ServeHTTP(w, r)
	})
}

// NewNativeHandler serves Brief's own HTTP/JSON API from node n: what the
// OpenSearch API has no place for (the node's root with its data_dir,
// Brief's views of nodes, indexes, shards and copysets, drain). Every
// index is an ES index, made, written and searched through the OpenSearch
// API alone. NewHTTPHandler mounts it under /_brief/.
func NewNativeHandler(n *Node) http.Handler {
	h := &httpAPI{n: n}
	mux := http.NewServeMux()
	mux.HandleFunc("GET /{$}", h.root)
	mux.HandleFunc("GET /_cluster/health", h.health)
	mux.HandleFunc("GET /_cat/nodes", h.catNodes)
	mux.HandleFunc("GET /_cat/indices", h.catIndices)
	mux.HandleFunc("GET /_cat/shards", h.catShards)
	mux.HandleFunc("GET /_cat/copysets", h.catCopysets)
	mux.HandleFunc("POST /_brief/drain/{node}", h.drain(true))
	mux.HandleFunc("DELETE /_brief/drain/{node}", h.drain(false))
	// indexes, documents and searches are the OpenSearch API's alone
	mux.HandleFunc("/", func(w http.ResponseWriter, r *http.Request) {
		writeErr(w, 404, "no_handler_found_exception", "Brief's own API has no "+r.Method+" "+NativePrefix+r.URL.Path+
			": indexes, documents and searches are the OpenSearch API's, at the root")
	})
	return mux
}

type httpAPI struct{ n *Node }

func reqCtx(r *http.Request) (context.Context, context.CancelFunc) {
	d := 30 * time.Second
	if t := r.URL.Query().Get("timeout"); t != "" {
		if pd, err := time.ParseDuration(t); err == nil && pd > 0 {
			d = pd
		}
	}
	return context.WithTimeout(r.Context(), d)
}

func writeJSON(w http.ResponseWriter, code int, v any) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(code)
	enc := json.NewEncoder(w)
	enc.SetEscapeHTML(false)
	enc.Encode(v)
}

func writeErr(w http.ResponseWriter, code int, typ, reason string) {
	writeJSON(w, code, map[string]any{"error": map[string]any{"type": typ, "reason": reason}, "status": code})
}

// writeFailure maps an error to an HTTP status and error type.
func writeFailure(w http.ResponseWriter, err error) {
	switch {
	case errors.Is(err, ErrNotFound):
		writeErr(w, 404, "index_not_found_exception", err.Error())
	case errors.Is(err, ErrIndexExists):
		writeErr(w, 400, "resource_already_exists_exception", err.Error())
	case errors.Is(err, ErrInvalid):
		writeErr(w, 400, "illegal_argument_exception", err.Error())
	case errors.Is(err, context.DeadlineExceeded) || retryable(err):
		writeErr(w, 503, "unavailable_shards_exception", err.Error())
	default:
		writeErr(w, 500, "exception", err.Error())
	}
}

// errBodyTooLarge: a request body over its limit.
var errBodyTooLarge = errors.New("request body too large")

// readAllSized reads rd to its end, at most limit bytes (more is
// errBodyTooLarge). With n, the length the request declared
// (Content-Length; -1 unknown), it reads into one buffer of that size
// rather than growing one by doubling, as io.ReadAll does.
func readAllSized(rd io.Reader, n, limit int64) ([]byte, error) {
	if n > limit {
		return nil, errBodyTooLarge
	}
	if n < 0 {
		b, err := io.ReadAll(io.LimitReader(rd, limit+1))
		if err == nil && int64(len(b)) > limit {
			return nil, errBodyTooLarge
		}
		return b, err
	}
	b := make([]byte, n)
	if _, err := io.ReadFull(rd, b); err != nil {
		return nil, err
	}
	// a body longer than declared (net/http's server ends it there)
	var one [1]byte
	if k, _ := rd.Read(one[:]); k > 0 {
		more, err := io.ReadAll(io.LimitReader(rd, limit-n))
		if err != nil {
			return nil, err
		}
		b = append(append(b, one[0]), more...)
		if int64(len(b)) > limit {
			return nil, errBodyTooLarge
		}
	}
	return b, nil
}

func (h *httpAPI) root(w http.ResponseWriter, r *http.Request) {
	out := map[string]any{"name": h.n.ID(), "tagline": "brief: distributed full-text search"}
	// where this node stores documents, so ingest tools keep out of it
	if root := h.n.StorageRoot(); root != "" {
		out["data_dir"] = root
	}
	writeJSON(w, 200, out)
}

// drain starts (on) or cancels a node drain (DETAILED_DESIGN §19.4).
func (h *httpAPI) drain(on bool) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		ctx, cancel := reqCtx(r)
		defer cancel()
		id := r.PathValue("node")
		if _, ok := h.n.curView().nodes[id]; on && !ok {
			writeErr(w, 400, "illegal_argument_exception", "unknown node ["+id+"]")
			return
		}
		if err := h.n.Drain(ctx, id, on); err != nil {
			writeFailure(w, err)
			return
		}
		writeJSON(w, 200, map[string]any{"acknowledged": true, "node": id, "draining": on})
	}
}

func (h *httpAPI) health(w http.ResponseWriter, r *http.Request) {
	ctx, cancel := reqCtx(r)
	defer cancel()
	writeJSON(w, 200, h.n.Health(ctx))
}

type catNode struct {
	NodeInfo
	Live bool `json:"live"`
}

func (h *httpAPI) catNodes(w http.ResponseWriter, r *http.Request) {
	ctx, cancel := reqCtx(r)
	defer cancel()
	st := h.n.Status(ctx)
	live := map[NodeID]bool{}
	for _, id := range st.Live {
		live[id] = true
	}
	out := []catNode{}
	for _, ni := range st.Nodes {
		out = append(out, catNode{NodeInfo: ni, Live: live[ni.ID]})
	}
	writeJSON(w, 200, out)
}

func (h *httpAPI) catIndices(w http.ResponseWriter, r *http.Request) {
	ctx, cancel := reqCtx(r)
	defer cancel()
	out := h.n.Status(ctx).Indexes
	if out == nil {
		out = []*IndexMeta{}
	}
	writeJSON(w, 200, out)
}

func (h *httpAPI) catShards(w http.ResponseWriter, r *http.Request) {
	ctx, cancel := reqCtx(r)
	defer cancel()
	out := h.n.ShardStatus(ctx)
	if out == nil {
		out = []ReplicaStatus{}
	}
	writeJSON(w, 200, out)
}

func (h *httpAPI) catCopysets(w http.ResponseWriter, r *http.Request) {
	ctx, cancel := reqCtx(r)
	defer cancel()
	out := h.n.Status(ctx).Copysets
	if out == nil {
		out = []*CopysetRec{}
	}
	writeJSON(w, 200, out)
}
