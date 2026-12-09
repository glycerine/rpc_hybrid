package brief

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"strconv"
	"strings"
	"time"

	"github.com/glycerine/bleve/v2"
)

// MaxHTTPBody bounds request bodies (bulk included): room for a
// MaxFileDocBytes file once JSON-encoded, with the rest of its batch.
const MaxHTTPBody = 256 << 20

// NativePrefix is where Brief's own HTTP API lives on the shared listener.
const NativePrefix = "/_brief"

// NewHTTPHandler is a node's HTTP API: the REST API both dialects share
// (OpenSearch's and Elasticsearch's; DETAILED_DESIGN §20) at the root,
// always on, and Brief's own API
// (§12: bleve mappings and queries, admin) under /_brief/.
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

// NewNativeHandler serves Brief's own HTTP/JSON API, in the style of the
// Elasticsearch and OpenSearch search APIs
// (DETAILED_DESIGN §12) from node n, which coordinates every request.
// NewHTTPHandler mounts it under /_brief/.
func NewNativeHandler(n *Node) http.Handler {
	h := &httpAPI{n: n}
	mux := http.NewServeMux()
	mux.HandleFunc("GET /{$}", h.root)
	mux.HandleFunc("PUT /{index}", h.createIndex)
	mux.HandleFunc("DELETE /{index}", h.deleteIndex)
	mux.HandleFunc("GET /{index}", h.getIndex)
	mux.HandleFunc("PUT /{index}/_doc/{id}", h.indexDoc(OpIndex))
	mux.HandleFunc("POST /{index}/_doc/{id}", h.indexDoc(OpIndex))
	mux.HandleFunc("POST /{index}/_doc", h.indexDoc(OpIndex))
	mux.HandleFunc("PUT /{index}/_create/{id}", h.indexDoc(OpCreate))
	mux.HandleFunc("POST /{index}/_create/{id}", h.indexDoc(OpCreate))
	mux.HandleFunc("POST /{index}/_update/{id}", h.updateDoc)
	mux.HandleFunc("GET /{index}/_doc/{id}", h.getDoc)
	mux.HandleFunc("DELETE /{index}/_doc/{id}", h.deleteDoc)
	mux.HandleFunc("POST /_bulk", h.bulk)
	mux.HandleFunc("POST /{index}/_bulk", h.bulk)
	mux.HandleFunc("GET /{index}/_search", h.search)
	mux.HandleFunc("POST /{index}/_search", h.search)
	mux.HandleFunc("GET /_cluster/health", h.health)
	mux.HandleFunc("GET /_cat/nodes", h.catNodes)
	mux.HandleFunc("GET /_cat/indices", h.catIndices)
	mux.HandleFunc("GET /_cat/shards", h.catShards)
	mux.HandleFunc("GET /_cat/copysets", h.catCopysets)
	mux.HandleFunc("POST /_brief/drain/{node}", h.drain(true))
	mux.HandleFunc("DELETE /_brief/drain/{node}", h.drain(false))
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

func readBody(r *http.Request) ([]byte, error) {
	b, err := readAllSized(r.Body, r.ContentLength, MaxHTTPBody)
	if errors.Is(err, errBodyTooLarge) {
		return nil, fmt.Errorf("%w: over %d MB", errBodyTooLarge, MaxHTTPBody>>20)
	}
	return b, err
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

func (h *httpAPI) createIndex(w http.ResponseWriter, r *http.Request) {
	body, err := readBody(r)
	if err != nil {
		writeErr(w, 400, "parse_exception", err.Error())
		return
	}
	var req struct {
		Settings struct {
			Shards       int    `json:"shards"`
			NumberShards int    `json:"number_of_shards"`
			Durability   string `json:"durability"`
			AllField     bool   `json:"all_field"`
		} `json:"settings"`
		Mappings json.RawMessage `json:"mappings"`
	}
	if len(bytes.TrimSpace(body)) > 0 {
		if err := json.Unmarshal(body, &req); err != nil {
			writeErr(w, 400, "parse_exception", err.Error())
			return
		}
	}
	spec := IndexSpec{Name: r.PathValue("index"), Shards: max(req.Settings.Shards, req.Settings.NumberShards), Durability: req.Settings.Durability,
		AllField: req.Settings.AllField}
	switch spec.Durability {
	case "", "durable", "async":
	default:
		writeErr(w, 400, "illegal_argument_exception", fmt.Sprintf("settings.durability [%s] must be durable or async", spec.Durability))
		return
	}
	if len(req.Mappings) > 0 && string(req.Mappings) != "null" {
		spec.Mapping = req.Mappings
	}
	if err := ValidIndexName(spec.Name); err != nil {
		writeErr(w, 400, "invalid_index_name_exception", err.Error())
		return
	}
	ctx, cancel := reqCtx(r)
	defer cancel()
	if err := h.n.CreateIndex(ctx, spec); err != nil {
		writeFailure(w, err)
		return
	}
	writeJSON(w, 200, map[string]any{"acknowledged": true, "index": spec.Name})
}

func (h *httpAPI) deleteIndex(w http.ResponseWriter, r *http.Request) {
	ctx, cancel := reqCtx(r)
	defer cancel()
	if err := h.n.DeleteIndex(ctx, r.PathValue("index")); err != nil {
		writeFailure(w, err)
		return
	}
	writeJSON(w, 200, map[string]any{"acknowledged": true})
}

func (h *httpAPI) getIndex(w http.ResponseWriter, r *http.Request) {
	ctx, cancel := reqCtx(r)
	defer cancel()
	m, err := h.n.indexMeta(ctx, r.PathValue("index"))
	if err != nil {
		writeFailure(w, err)
		return
	}
	writeJSON(w, 200, m)
}

// docResult renders one write result in the Elasticsearch shape.
func docResult(index string, res WriteResult) map[string]any {
	m := map[string]any{"_index": index, "_id": res.ID, "result": res.Result, "status": res.Status}
	if res.Version > 0 {
		m["_version"], m["_seq_no"], m["_primary_term"] = res.Version, res.Seq, res.Term
		m["_shard"] = res.Shard // for a later search's min_seqno=<shard>:<seq>
	}
	if res.Error != "" {
		m["error"] = map[string]any{"type": res.Error, "reason": res.Error}
	}
	return m
}

// catalogBlocked: the index's catalog definition carries a write block.
// A block set through the ES API is also in the shard configs, where the
// primary enforces it for every writer; a split target is blocked only
// here while the seeders copy into it (DETAILED_DESIGN §22), and Brief's
// own API must honour that too.
func (h *httpAPI) catalogBlocked(index string) bool {
	m := h.n.curView().catalog[index]
	return m != nil && len(m.ES) > 0 && esDef(m).blocked()
}

// writeOne runs a single-document write and replies with its result.
func (h *httpAPI) writeOne(w http.ResponseWriter, r *http.Request, index string, req WriteReq) {
	if h.catalogBlocked(index) {
		writeErr(w, 403, "cluster_block_exception", fmt.Sprintf("index [%s] blocked by: [FORBIDDEN/8/index write (api)];", index))
		return
	}
	ctx, cancel := reqCtx(r)
	defer cancel()
	res, err := h.n.Bulk(ctx, index, []WriteReq{req})
	if err != nil {
		writeFailure(w, err)
		return
	}
	writeJSON(w, res[0].Status, docResult(index, res[0]))
}

func parseIfParams(r *http.Request, req *WriteReq) error {
	q := r.URL.Query()
	if s := q.Get("if_seq_no"); s != "" {
		v, err := strconv.ParseUint(s, 10, 64)
		if err != nil {
			return err
		}
		req.IfSeq = &v
	}
	if s := q.Get("if_primary_term"); s != "" {
		v, err := strconv.ParseInt(s, 10, 64)
		if err != nil {
			return err
		}
		req.IfTerm = &v
	}
	return nil
}

func (h *httpAPI) indexDoc(op string) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		body, err := readBody(r)
		if err != nil {
			writeErr(w, 400, "parse_exception", err.Error())
			return
		}
		req := WriteReq{Op: op, ID: r.PathValue("id"), Source: body}
		if err := parseIfParams(r, &req); err != nil {
			writeErr(w, 400, "illegal_argument_exception", err.Error())
			return
		}
		h.writeOne(w, r, r.PathValue("index"), req)
	}
}

type updateBody struct {
	Doc    json.RawMessage `json:"doc"`
	Upsert bool            `json:"doc_as_upsert"`
}

func (h *httpAPI) updateDoc(w http.ResponseWriter, r *http.Request) {
	body, err := readBody(r)
	if err != nil {
		writeErr(w, 400, "parse_exception", err.Error())
		return
	}
	var u updateBody
	if err := json.Unmarshal(body, &u); err != nil || len(u.Doc) == 0 {
		writeErr(w, 400, "parse_exception", "update body must be {\"doc\":{...}}")
		return
	}
	req := WriteReq{Op: OpUpdate, ID: r.PathValue("id"), Source: u.Doc, Upsert: u.Upsert}
	if err := parseIfParams(r, &req); err != nil {
		writeErr(w, 400, "illegal_argument_exception", err.Error())
		return
	}
	h.writeOne(w, r, r.PathValue("index"), req)
}

func (h *httpAPI) deleteDoc(w http.ResponseWriter, r *http.Request) {
	req := WriteReq{Op: OpDelete, ID: r.PathValue("id")}
	if err := parseIfParams(r, &req); err != nil {
		writeErr(w, 400, "illegal_argument_exception", err.Error())
		return
	}
	h.writeOne(w, r, r.PathValue("index"), req)
}

func (h *httpAPI) getDoc(w http.ResponseWriter, r *http.Request) {
	ctx, cancel := reqCtx(r)
	defer cancel()
	index, id := r.PathValue("index"), r.PathValue("id")
	d, err := h.n.Get(ctx, index, id)
	if err != nil {
		writeFailure(w, err)
		return
	}
	if d == nil {
		writeJSON(w, 404, map[string]any{"_index": index, "_id": id, "found": false})
		return
	}
	if d.FileError != "" { // kept by path, and its file moved on
		writeErr(w, 500, "brief_source_file_exception", d.FileError)
		return
	}
	writeJSON(w, 200, map[string]any{"_index": index, "_id": id, "found": true, "_version": d.Version,
		"_seq_no": d.Seq, "_primary_term": d.Term, "_source": json.RawMessage(d.Source)})
}

// bulkItem is one parsed NDJSON action.
type bulkItem struct {
	action string
	index  string
	req    WriteReq
	res    WriteResult
}

type bulkMeta struct {
	Index  string  `json:"_index"`
	ID     string  `json:"_id"`
	IfSeq  *uint64 `json:"if_seq_no"`
	IfTerm *int64  `json:"if_primary_term"`
}

// parseBulk parses an NDJSON bulk body. A malformed body fails as a whole.
// parseBulkBytes parses an NDJSON bulk body. A malformed body fails as a
// whole. Its lines are not copied: each document's source is a slice of
// body, which nothing changes after.
func parseBulkBytes(body []byte, defIndex string) ([]*bulkItem, error) {
	var items []*bulkItem
	line := 0
	rest := body
	next := func() ([]byte, bool) {
		for len(rest) > 0 {
			l := rest
			if i := bytes.IndexByte(rest, '\n'); i >= 0 {
				l, rest = rest[:i], rest[i+1:]
			} else {
				rest = nil
			}
			line++
			if b := bytes.TrimSpace(l); len(b) > 0 {
				return b, true
			}
		}
		return nil, false
	}
	for {
		b, ok := next()
		if !ok {
			break
		}
		var act map[string]bulkMeta
		if err := json.Unmarshal(b, &act); err != nil || len(act) != 1 {
			return nil, fmt.Errorf("line %d: malformed action %q", line, b)
		}
		it := &bulkItem{}
		var meta bulkMeta
		for k, v := range act {
			it.action, meta = k, v
		}
		it.index = meta.Index
		if it.index == "" {
			it.index = defIndex
		}
		it.req = WriteReq{ID: meta.ID, IfSeq: meta.IfSeq, IfTerm: meta.IfTerm}
		switch it.action {
		case "index", "create", "update":
			src, ok := next()
			if !ok {
				return nil, fmt.Errorf("line %d: %s action without a source line", line, it.action)
			}
			it.req.Source = src
			it.req.Op = OpIndex
			if it.action == "create" {
				it.req.Op = OpCreate
			}
			if it.action == "update" {
				var u updateBody
				if err := json.Unmarshal(src, &u); err != nil || len(u.Doc) == 0 {
					return nil, fmt.Errorf("line %d: update source must be {\"doc\":{...}}", line)
				}
				it.req.Op, it.req.Source, it.req.Upsert = OpUpdate, u.Doc, u.Upsert
			}
		case "delete":
			it.req.Op = OpDelete
		default:
			return nil, fmt.Errorf("line %d: unknown bulk action %q", line, it.action)
		}
		items = append(items, it)
	}
	return items, nil
}

func (h *httpAPI) bulk(w http.ResponseWriter, r *http.Request) {
	t0 := time.Now()
	body, err := readBody(r)
	if errors.Is(err, errBodyTooLarge) {
		writeErr(w, 413, "content_too_long_exception", err.Error())
		return
	}
	if err != nil {
		writeErr(w, 400, "parse_exception", err.Error())
		return
	}
	items, err := parseBulkBytes(body, r.PathValue("index"))
	if err != nil {
		writeErr(w, 400, "parse_exception", err.Error())
		return
	}
	ctx, cancel := reqCtx(r)
	defer cancel()
	byPath := r.URL.Query().Get("brief_files") == "true" // es_fileref.go
	fileBudget := int64(MaxHTTPBody)                     // the files one request has read, as if sent
	byIndex := map[string][]*bulkItem{}
	var order []string
	for _, it := range items {
		if it.index == "" {
			it.res = WriteResult{ID: it.req.ID, Result: ResultError, Status: 400, Error: "action_request_validation_exception: index is missing"}
			continue
		}
		if byPath && it.req.Op != OpDelete {
			if it.req.Op == OpUpdate {
				it.res = WriteResult{ID: it.req.ID, Result: ResultError, Status: 400, Error: "brief_files takes index and create, not update"}
				continue
			}
			src, ref, e := readFileItem(it.req.Source, &fileBudget)
			if e != nil {
				it.res = WriteResult{ID: it.req.ID, Result: ResultError, Status: e.Status, Error: e.Type + ": " + e.Reason}
				continue
			}
			it.req.Source, it.req.Ref = src, ref
			if it.req.ID == "" {
				it.req.ID = fileDocID(ref.Path)
			}
		}
		if byIndex[it.index] == nil {
			order = append(order, it.index)
		}
		byIndex[it.index] = append(byIndex[it.index], it)
	}
	for _, index := range order {
		group := byIndex[index]
		reqs := make([]WriteReq, len(group))
		for i, it := range group {
			reqs[i] = it.req
		}
		if h.catalogBlocked(index) {
			for _, it := range group {
				it.res = WriteResult{ID: it.req.ID, Result: ResultError, Status: 403, Error: ErrIndexBlocked.Error()}
			}
			continue
		}
		res, err := h.n.Bulk(ctx, index, reqs)
		for i, it := range group {
			switch {
			case err != nil && errors.Is(err, ErrNotFound):
				it.res = WriteResult{ID: it.req.ID, Result: ResultError, Status: 404, Error: "index_not_found_exception"}
			case err != nil && res == nil:
				it.res = WriteResult{ID: it.req.ID, Result: ResultError, Status: 503, Error: err.Error()}
			default:
				it.res = res[i]
				it.res.ID = reqs[i].ID
			}
		}
	}
	anyErr := false
	out := make([]map[string]any, len(items))
	for i, it := range items {
		if it.res.Status >= 400 && !(it.action == "delete" && it.res.Status == 404) {
			anyErr = true
		}
		out[i] = map[string]any{it.action: docResult(it.index, it.res)}
	}
	writeJSON(w, 200, map[string]any{"took": time.Since(t0).Milliseconds(), "errors": anyErr, "items": out})
}

// searchRequest builds a bleve request from the body (bleve's JSON form)
// or from URL parameters (q, size, from, sort, highlight, facet).
func searchRequest(r *http.Request) (*bleve.SearchRequest, error) {
	body, err := readBody(r)
	if err != nil {
		return nil, err
	}
	q := r.URL.Query()
	var req *bleve.SearchRequest
	if len(bytes.TrimSpace(body)) > 0 {
		req = &bleve.SearchRequest{}
		if err := json.Unmarshal(body, req); err != nil {
			return nil, err
		}
		if req.Query == nil {
			req.Query = bleve.NewMatchAllQuery()
		}
	} else {
		qs := q.Get("q")
		if qs == "" {
			req = bleve.NewSearchRequest(bleve.NewMatchAllQuery())
		} else {
			req = bleve.NewSearchRequest(bleve.NewQueryStringQuery(qs))
		}
		if s := q.Get("sort"); s != "" {
			req.SortBy(strings.Split(s, ","))
		}
		for _, f := range q["facet"] {
			req.AddFacet(f, bleve.NewFacetRequest(f, 10))
		}
	}
	if s := q.Get("size"); s != "" {
		v, err := strconv.Atoi(s)
		if err != nil || v < 0 {
			return nil, fmt.Errorf("bad size %q", s)
		}
		req.Size = v
	}
	if s := q.Get("from"); s != "" {
		v, err := strconv.Atoi(s)
		if err != nil || v < 0 {
			return nil, fmt.Errorf("bad from %q", s)
		}
		req.From = v
	}
	if q.Get("highlight") != "" && req.Highlight == nil {
		req.Highlight = bleve.NewHighlight()
	}
	if err := req.Validate(); err != nil {
		return nil, err
	}
	return req, nil
}

func (h *httpAPI) search(w http.ResponseWriter, r *http.Request) {
	req, err := searchRequest(r)
	if err != nil {
		writeErr(w, 400, "parse_exception", err.Error())
		return
	}
	ctx, cancel := reqCtx(r)
	defer cancel()
	index := r.PathValue("index")
	// Brief defaults to read-your-writes search; refresh=false opts out.
	opts := SearchOptions{WaitIndexed: r.URL.Query().Get("refresh") != "false"}
	if v := r.URL.Query().Get("min_seqno"); v != "" {
		if opts.MinSeqNo, err = parseMinSeqNo(v); err != nil {
			writeErr(w, 400, "illegal_argument_exception", err.Error())
			return
		}
	}
	// Brief stores no fields in bleve, so bleve's highlighter has nothing
	// to cut: ask for term locations and cut the fragments from _source
	hl := req.Highlight
	if hl != nil {
		req.Highlight, req.IncludeLocations = nil, true
	}
	res, err := h.n.Search(ctx, index, req, opts)
	if err != nil {
		writeFailure(w, err)
		return
	}
	if hl != nil {
		nativeHighlight(res, hl.Fields)
	}
	writeJSON(w, 200, renderSearch(index, res))
}

// parseMinSeqNo parses min_seqno=<shard>:<seqno>[,<shard>:<seqno>...].
func parseMinSeqNo(v string) (map[int]uint64, error) {
	out := map[int]uint64{}
	for _, part := range strings.Split(v, ",") {
		sh, sq, ok := strings.Cut(strings.TrimSpace(part), ":")
		n, err1 := strconv.Atoi(sh)
		s, err2 := strconv.ParseUint(sq, 10, 64)
		if !ok || err1 != nil || err2 != nil || n < 0 {
			return nil, fmt.Errorf("min_seqno must be <shard>:<seqno>[,...], got [%s]", v)
		}
		out[n] = max(out[n], s)
	}
	return out, nil
}

func renderSearch(index string, res *SearchResponse) map[string]any {
	hits := make([]map[string]any, 0, len(res.Hits))
	for _, h := range res.Hits {
		m := map[string]any{"_index": index, "_id": h.ID, "_score": h.Score}
		if h.Source != nil {
			m["_source"] = h.Source
		}
		if len(h.Sort) > 0 {
			m["sort"] = h.Sort
		}
		if len(h.Fragments) > 0 {
			m["highlight"] = h.Fragments
		}
		if len(h.Fields) > 0 {
			m["fields"] = h.Fields
		}
		hits = append(hits, m)
	}
	out := map[string]any{"took": res.Took.Milliseconds(), "timed_out": false, "_shards": res.Shards,
		"hits": map[string]any{"total": res.Total, "max_score": res.MaxScore, "hits": hits}}
	if len(res.Facets) > 0 {
		out["facets"] = res.Facets
	}
	return out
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
