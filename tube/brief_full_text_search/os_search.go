package brief

import (
	"bytes"
	"encoding/json"
	"fmt"
	"net/http"
	"sort"
)

// OpenSearch search-dialect differences (OPENSEARCH_DASH_SPEC §4.1, §4.2,
// §4.7): phase_took, runtime_mappings refused, no async search, and the
// search response's field order.

func init() {
	esRouteHooks = append(esRouteHooks, func(a *esAPI) {
		for i := range a.routes {
			rt := &a.routes[i]
			if len(rt.pattern) == 0 {
				continue
			}
			switch rt.pattern[len(rt.pattern)-1] {
			case "_search":
				// OpenSearch's ?phase_took (RestSearchAction); the ES
				// dialect refuses it in search()
				rt.params["phase_took"] = true
			case "_msearch":
				// OSD's batched searches send it; OpenSearch 3 and ES 9 accept it
				rt.params["ignore_throttled"] = true
			}
		}
	})
}

// osPhaseTook is OpenSearch's phase_took object, in its field order.
type osPhaseTook struct {
	DfsPreQuery int64 `json:"dfs_pre_query"`
	Query       int64 `json:"query"`
	Fetch       int64 `json:"fetch"`
	DfsQuery    int64 `json:"dfs_query"`
	Expand      int64 `json:"expand"`
	CanMatch    int64 `json:"can_match"`
}

// osSearchKeyOrder is SearchResponse.innerToXContent's field order
// [os: action/search/SearchResponse.java].
var osSearchKeyOrder = []string{"_scroll_id", "pit_id", "took", "phase_took", "timed_out", "terminated_early",
	"num_reduce_phases", "_shards", "_clusters", "hits", "aggregations", "suggest", "profile"}

// osOrdered is a JSON object whose keys come out in a given order (the
// rest after them, sorted).
type osOrdered struct {
	m     map[string]any
	order []string
}

func (o osOrdered) MarshalJSON() ([]byte, error) {
	var buf bytes.Buffer
	enc := json.NewEncoder(&buf)
	enc.SetEscapeHTML(false)
	seen := map[string]bool{}
	var keys []string
	for _, k := range o.order {
		if _, ok := o.m[k]; ok {
			keys = append(keys, k)
			seen[k] = true
		}
	}
	var rest []string
	for k := range o.m {
		if !seen[k] {
			rest = append(rest, k)
		}
	}
	sort.Strings(rest)
	keys = append(keys, rest...)
	buf.WriteByte('{')
	for i, k := range keys {
		if i > 0 {
			buf.WriteByte(',')
		}
		if err := enc.Encode(k); err != nil {
			return nil, err
		}
		buf.Truncate(buf.Len() - 1) // Encode's newline
		buf.WriteByte(':')
		if err := enc.Encode(o.m[k]); err != nil {
			return nil, err
		}
		buf.Truncate(buf.Len() - 1)
	}
	buf.WriteByte('}')
	return buf.Bytes(), nil
}

// osSearchOut orders a search response for the OpenSearch dialect; the
// ES dialect keeps Brief's usual (sorted) output.
func osSearchOut(q *esReq, resp map[string]any) any {
	if q == nil || !q.os {
		return resp
	}
	return osOrdered{m: resp, order: osSearchKeyOrder}
}

// osRejectRuntime refuses runtime_mappings in the OpenSearch dialect with
// OpenSearch's parsing_exception, located like Jackson locates the value's
// START_OBJECT (1-based line and column).
func osRejectRuntime(raw []byte, body map[string]any) error {
	v, ok := body["runtime_mappings"]
	if !ok {
		return nil
	}
	if _, isObj := v.(map[string]any); !isObj {
		return nil // OpenSearch: an unknown key of another token; left to the parser
	}
	line, col := 1, 1
	if off := osValueOffset(raw, "runtime_mappings"); off >= 0 {
		start := bytes.LastIndexByte(raw[:off], '\n') + 1
		line = bytes.Count(raw[:off], []byte{'\n'}) + 1
		col = off - start + 1
	}
	return esErr(400, "parsing_exception", "Unknown key for a START_OBJECT in [runtime_mappings].").with("line", line).with("col", col)
}

// osValueOffset finds the byte offset of the value of top-level key k in
// the JSON object raw, or -1.
func osValueOffset(raw []byte, k string) int {
	dec := json.NewDecoder(bytes.NewReader(raw))
	depth, wantKey := 0, false
	for {
		tok, err := dec.Token()
		if err != nil {
			return -1
		}
		if d, ok := tok.(json.Delim); ok {
			switch d {
			case '{', '[':
				depth++
				wantKey = depth == 1
			case '}', ']':
				depth--
				wantKey = depth == 1
			}
			continue
		}
		if depth != 1 {
			continue
		}
		if !wantKey {
			wantKey = true // a scalar value: a key comes next
			continue
		}
		if s, _ := tok.(string); s == k {
			off := int(dec.InputOffset())
			for off < len(raw) && bytes.IndexByte([]byte(": \t\r\n"), raw[off]) >= 0 {
				off++
			}
			return off
		}
		wantKey = false
	}
}

// osNoHandler is OpenSearch's answer to a route it does not have.
func osNoHandler(q *esReq) error {
	e := esErr(400, "illegal_argument_exception", "no handler found for uri [%s] and method [%s]", q.r.URL.Path, q.r.Method)
	e.Plain = true
	return e
}

// osAsyncSearch answers the ES async-search routes in the OpenSearch
// dialect: OpenSearch has none (async search is a plugin under
// /_plugins/_asynchronous_search). POST /_async_search matches its
// /{index} routes, which do not take POST.
func osAsyncSearch(q *esReq) error {
	if q.r.Method == http.MethodPost && q.vars["index"] == "" {
		q.w.Header().Set("Allow", "GET,PUT,HEAD,DELETE")
		e := esErr(405, "method_not_allowed", "%s", fmt.Sprintf("Incorrect HTTP method for uri [%s] and method [%s], allowed: [GET, PUT, HEAD, DELETE]", q.r.URL.RequestURI(), q.r.Method))
		e.Plain = true
		return e
	}
	return osNoHandler(q)
}
