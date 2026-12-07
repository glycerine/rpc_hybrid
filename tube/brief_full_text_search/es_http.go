package brief

import "net/http"

// ESConfig configures the Elasticsearch-compatible API (DETAILED_DESIGN §20).
type ESConfig struct {
	Version     string // reported ES version; default 9.5.0
	ClusterName string // default "brief"
}

// NewESHandler serves the Elasticsearch REST API subset Kibana uses.
func NewESHandler(n *Node, cfg ESConfig) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.WriteHeader(501)
	})
}

func applyFilterPath(v any, fp string) any { return v }
