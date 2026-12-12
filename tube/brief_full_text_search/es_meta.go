package brief

// File naming: es_*.go files hold the REST core that the OpenSearch and
// Elasticsearch dialects share (named for the API both inherited, not
// for Elasticsearch alone); os_*.go files hold what only OpenSearch has.
// See the header of es_http.go.

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"maps"
	"sort"
	"strconv"
	"strings"
	"time"
)

// Elasticsearch metadata kept in the control plane (DETAILED_DESIGN §20.3):
// index definitions (in IndexMeta.ES), the alias record, and generic
// resources (templates, ILM, pipelines, data streams, cluster settings).

const (
	TableES   = "es"      // <kind>/<name> -> JSON
	esAliases = "aliases" // the one alias record in TableES
)

// esIndexDef is IndexMeta.ES.
type esIndexDef struct {
	Mappings   map[string]any    `json:"mappings"`
	Settings   map[string]string `json:"settings"` // flat, "index." prefixed, string values
	DataStream string            `json:"data_stream,omitempty"`
	// RecoveredFrom: "snapshot/<repo>/<snapshot>" for an index restored
	// from a snapshot (its primaries' recoveries, _cat/recovery).
	RecoveredFrom string `json:"recovered_from,omitempty"`
}

func decodeJSONNumber(b []byte, v any) error {
	d := json.NewDecoder(bytes.NewReader(b))
	d.UseNumber()
	return d.Decode(v)
}

func esDef(m *IndexMeta) *esIndexDef {
	d := &esIndexDef{}
	if len(m.ES) > 0 {
		decodeJSONNumber(m.ES, d)
	}
	if d.Mappings == nil {
		d.Mappings = map[string]any{}
	}
	if d.Settings == nil {
		d.Settings = map[string]string{}
	}
	return d
}

func (d *esIndexDef) hidden() bool { return d.Settings["index.hidden"] == "true" }
func (d *esIndexDef) blocked() bool {
	return d.Settings["index.blocks.write"] == "true" || d.Settings["index.blocks.read_only"] == "true"
}

// ---------------- settings ----------------

// flattenSettings turns {"index":{"number_of_shards":"1","mapping.x":1}} or
// {"number_of_shards":1} into {"index.number_of_shards":"1", ...}.
func flattenSettings(in map[string]any) map[string]string {
	out := map[string]string{}
	var walk func(prefix string, v any)
	walk = func(prefix string, v any) {
		switch x := v.(type) {
		case map[string]any:
			for k, c := range x {
				p := k
				if prefix != "" {
					p = prefix + "." + k
				}
				walk(p, c)
			}
		case []any:
			var parts []string
			for _, c := range x {
				parts = append(parts, scalarString(c))
			}
			out[prefix] = strings.Join(parts, ",")
		case nil:
			out[prefix] = ""
		default:
			out[prefix] = scalarString(x)
		}
	}
	walk("", in)
	r := map[string]string{}
	for k, v := range out {
		if !strings.HasPrefix(k, "index.") && !strings.HasPrefix(k, "archived.") {
			k = "index." + k
		}
		r[k] = v
	}
	return r
}

func scalarString(v any) string {
	switch x := v.(type) {
	case string:
		return x
	case json.Number:
		return x.String()
	case bool:
		return strconv.FormatBool(x)
	case float64:
		return strconv.FormatFloat(x, 'f', -1, 64)
	case nil:
		return ""
	}
	b, _ := json.Marshal(v)
	return string(b)
}

// nestSettings is the inverse of flattenSettings, for GET without
// flat_settings, as OpenSearch's Settings.getAsStructuredMap nests: under
// a key that already holds a value ("index.knn": "true"), the settings
// below it keep the dotted prefix ("knn.derived_source": {"enabled": ...}).
func nestSettings(flat map[string]string) map[string]any {
	out := map[string]any{}
	var put func(m map[string]any, prefix, setting, v string)
	put = func(m map[string]any, prefix, setting, v string) {
		i := strings.IndexByte(setting, '.')
		if i < 0 {
			if inner, ok := m[prefix+setting].(map[string]any); ok {
				for k, x := range inner {
					m[prefix+setting+"."+k] = x
				}
			}
			m[prefix+setting] = v
			return
		}
		key, rest := setting[:i], setting[i+1:]
		switch cur := m[prefix+key].(type) {
		case nil:
			sub := map[string]any{}
			put(sub, "", rest, v)
			m[prefix+key] = sub
		case map[string]any:
			put(cur, "", rest, v)
		default:
			put(m, prefix+key+".", rest, v)
		}
	}
	for _, k := range sortedKeysS(flat) {
		put(out, "", k, flat[k])
	}
	return out
}

func sortedKeysS[V any](m map[string]V) []string {
	r := make([]string, 0, len(m))
	for k := range m {
		r = append(r, k)
	}
	sort.Strings(r)
	return r
}

// ---------------- mappings ----------------

// esField is one mapped leaf field, by dotted path (multi-fields
// included, as "title.raw").
type esField struct {
	Path        string
	Type        string // keyword, text, long, date, boolean, object, nested, ...
	IgnoreAbove int
	Normalizer  string
	Format      string
	Index       bool // false: index: false
	Nested      string
	Raw         map[string]any
	// a text field's analyzers (es_analyzer.go); nil: standard
	Analyzer, SearchAnalyzer *esAnalyzer
}

// setAnalyzers sets f's analyzers from its mapping.
func (f *esField) setAnalyzers() {
	if s, ok := f.Raw["analyzer"].(string); ok {
		f.Analyzer = esAnalyzers[s]
	}
	if s, ok := f.Raw["search_analyzer"].(string); ok {
		f.SearchAnalyzer = esAnalyzers[s]
	}
}

// esFieldTable flattens mappings.properties into dotted paths.
func esFieldTable(mappings map[string]any) map[string]*esField {
	out := map[string]*esField{}
	var walk func(prefix string, props map[string]any, nested string)
	walk = func(prefix string, props map[string]any, nested string) {
		for name, v := range props {
			fm, ok := v.(map[string]any)
			if !ok {
				continue
			}
			p := name
			if prefix != "" {
				p = prefix + "." + name
			}
			typ, _ := fm["type"].(string)
			if typ == "" {
				if _, ok := fm["properties"]; ok {
					typ = "object"
				} else {
					typ = "object"
				}
			}
			f := &esField{Path: p, Type: typ, Index: fm["index"] != false, Nested: nested, Raw: fm}
			if n, ok := fm["ignore_above"]; ok {
				f.IgnoreAbove, _ = strconv.Atoi(scalarString(n))
			}
			f.Normalizer, _ = fm["normalizer"].(string)
			f.Format, _ = fm["format"].(string)
			f.setAnalyzers()
			if typ == "alias" {
				if target, _ := fm["path"].(string); target != "" {
					f.Raw = map[string]any{"path": target}
				}
			}
			out[p] = f
			if sub, ok := fm["properties"].(map[string]any); ok && fm["enabled"] != false {
				nn := nested
				if typ == "nested" {
					nn = p
				}
				walk(p, sub, nn)
			}
			if fields, ok := fm["fields"].(map[string]any); ok {
				for fname, fv := range fields {
					if fmm, ok := fv.(map[string]any); ok {
						t, _ := fmm["type"].(string)
						sf := &esField{Path: p + "." + fname, Type: t, Index: fmm["index"] != false, Nested: nested, Raw: fmm}
						if n, ok := fmm["ignore_above"]; ok {
							sf.IgnoreAbove, _ = strconv.Atoi(scalarString(n))
						}
						sf.Normalizer, _ = fmm["normalizer"].(string)
						sf.setAnalyzers()
						out[sf.Path] = sf
					}
				}
			}
		}
	}
	if props, ok := mappings["properties"].(map[string]any); ok {
		walk("", props, "")
	}
	// field aliases resolve to their target
	for p, f := range out {
		if f.Type == "alias" {
			if t, _ := f.Raw["path"].(string); t != "" && out[t] != nil {
				cp := *out[t]
				cp.Path = p
				// its values are the target's
				cp.Raw = map[string]any{"__runtime_source": t}
				for k, v := range out[t].Raw {
					if k != "__runtime_source" {
						cp.Raw[k] = v
					}
				}
				out[p] = &cp
			}
		}
	}
	return out
}

// dynamicOf returns the dynamic setting of the object mapping m, inherited
// from parent.
func dynamicOf(m map[string]any, parent string) string {
	switch d := m["dynamic"].(type) {
	case string:
		return d
	case bool:
		return strconv.FormatBool(d)
	}
	return parent
}

// applyDynamic checks doc against mappings, adding the fields dynamic
// mapping introduces. It returns the (possibly) updated mappings and
// whether they changed. Strict violations and type mismatches are 400s.
func applyDynamic(mappings map[string]any, doc map[string]any) (map[string]any, bool, error) {
	out := deepCopyMap(mappings)
	changed := false
	var walk func(obj map[string]any, mobj map[string]any, path string, dyn string) error
	walk = func(obj map[string]any, mobj map[string]any, path string, dyn string) error {
		props, _ := mobj["properties"].(map[string]any)
		for _, k := range sortedKeys(obj) {
			v := obj[k]
			if strings.HasPrefix(k, "_") && path == "" && (k == "_id" || k == "_index" || k == "_source" || k == "_seq_no") {
				return esErr(400, "document_parsing_exception", "[1:2] Field [%s] is a metadata field and cannot be added inside a document. Use the index API request parameters.", k)
			}
			full := k
			if path != "" {
				full = path + "." + k
			}
			fm, _ := props[k].(map[string]any)
			if fm == nil {
				// dotted names map into objects ("a.b": 1 is a.b)
				if strings.Contains(k, ".") {
					parts := strings.SplitN(k, ".", 2)
					if err := walk(map[string]any{parts[0]: map[string]any{parts[1]: v}}, mobj, path, dyn); err != nil {
						return err
					}
					props, _ = mobj["properties"].(map[string]any)
					continue
				}
				switch dyn {
				case "strict":
					within := path
					if within == "" {
						within = "_doc"
					}
					return esErr(400, "strict_dynamic_mapping_exception",
						"[1:%d] mapping set to strict, dynamic introduction of [%s] within [%s] is not allowed", len(k)+4, k, within)
				case "false":
					continue
				}
				nm := inferMapping(v)
				if nm == nil {
					continue // null or empty array: no mapping yet
				}
				if props == nil {
					props = map[string]any{}
					mobj["properties"] = props
				}
				props[k] = nm
				fm = nm
				changed = true
			}
			if fm["enabled"] == false {
				continue
			}
			typ, _ := fm["type"].(string)
			if typ == "" || typ == "object" || typ == "nested" {
				for _, e := range asList(v) {
					switch x := e.(type) {
					case map[string]any:
						if err := walk(x, fm, full, dynamicOf(fm, dyn)); err != nil {
							return err
						}
					case nil:
					default:
						if typ != "" || fm["properties"] != nil {
							return esErr(400, "document_parsing_exception",
								"[1:2] object mapping for [%s] tried to parse field [%s] as object, but found a concrete value", full, k)
						}
					}
				}
				continue
			}
			for _, e := range asList(v) {
				if err := checkValue(full, typ, fm, e); err != nil {
					return err
				}
			}
		}
		return nil
	}
	if err := walk(doc, out, "", dynamicOf(out, "true")); err != nil {
		return nil, false, err
	}
	return out, changed, nil
}

func asList(v any) []any {
	if l, ok := v.([]any); ok {
		return l
	}
	return []any{v}
}

// checkReadsStrings reports whether checkValue looks at a string's text
// for a field of type typ. For every other type any string passes, so
// applyDynamicRaw gives it "" rather than decode the string; keep the two
// in step.
func checkReadsStrings(typ string) bool {
	switch typ {
	case "long", "integer", "short", "byte", "double", "float", "half_float", "scaled_float", "unsigned_long",
		"boolean", "date", "date_nanos":
		return true
	}
	return false
}

// checkValue rejects a value that does not fit its field's type.
func checkValue(path, typ string, fm map[string]any, v any) error {
	if v == nil || fm["ignore_malformed"] == true {
		return nil
	}
	bad := func() error {
		return esErr(400, "document_parsing_exception", "[1:2] failed to parse field [%s] of type [%s] in document", path, typ)
	}
	if _, isObj := v.(map[string]any); isObj {
		switch typ {
		case "flattened", "flat_object", "object", "nested", "geo_point", "geo_shape", "join", "date_range", "integer_range",
			"long_range", "float_range", "double_range", "ip_range", "aggregate_metric_double", "histogram",
			"dense_vector", "sparse_vector", "semantic_text", "rank_features", "passthrough":
			return nil
		}
		return bad()
	}
	switch typ {
	case "long", "integer", "short", "byte", "double", "float", "half_float", "scaled_float", "unsigned_long":
		switch x := v.(type) {
		case json.Number, float64:
			return nil
		case string:
			if _, err := strconv.ParseFloat(strings.TrimSpace(x), 64); err != nil && x != "" {
				return bad()
			}
		case bool:
			return bad()
		}
	case "boolean":
		switch x := v.(type) {
		case bool:
		case string:
			if x != "true" && x != "false" && x != "" {
				return bad()
			}
		default:
			return bad()
		}
	case "date", "date_nanos":
		if _, ok := toEpochMillis(v, scalarString(fm["format"])); !ok {
			return bad()
		}
	}
	return nil
}

// inferMapping is ES dynamic mapping for a new field.
func inferMapping(v any) map[string]any {
	switch x := v.(type) {
	case nil:
		return nil
	case []any:
		for _, e := range x {
			if m := inferMapping(e); m != nil {
				return m
			}
		}
		return nil
	case map[string]any:
		return map[string]any{"properties": map[string]any{}}
	case bool:
		return map[string]any{"type": "boolean"}
	case json.Number:
		if _, err := x.Int64(); err == nil {
			return map[string]any{"type": "long"}
		}
		return map[string]any{"type": "float"}
	case float64:
		if x == float64(int64(x)) {
			return map[string]any{"type": "long"}
		}
		return map[string]any{"type": "float"}
	case string:
		if looksLikeDate(x) {
			return map[string]any{"type": "date"}
		}
		return map[string]any{"type": "text", "fields": map[string]any{"keyword": map[string]any{"type": "keyword", "ignore_above": json.Number("256")}}}
	}
	return nil
}

// looksLikeDate is ES's default dynamic_date_formats:
// strict_date_optional_time || yyyy/MM/dd HH:mm:ss Z || yyyy/MM/dd Z.
func looksLikeDate(s string) bool {
	if len(s) < 10 || s[4] != '-' && s[4] != '/' {
		return false
	}
	_, ok := parseESDate(s)
	return ok
}

func deepCopyMap(m map[string]any) map[string]any {
	b, _ := json.Marshal(m)
	var out map[string]any
	decodeJSONNumber(b, &out)
	if out == nil {
		out = map[string]any{}
	}
	return out
}

// mergeMappings applies a PUT _mapping body to the current mappings: new
// fields are added, existing ones may gain multi-fields and updatable
// parameters, a type change is refused, _meta is replaced.
func mergeMappings(cur, upd map[string]any, update bool) (map[string]any, error) {
	out := deepCopyMap(cur)
	for k, v := range upd {
		switch k {
		case "properties":
			props, _ := out["properties"].(map[string]any)
			if props == nil {
				props = map[string]any{}
			}
			np, _ := v.(map[string]any)
			if err := mergeProps(props, np, "", update); err != nil {
				return nil, err
			}
			out["properties"] = props
		default:
			out[k] = v // _meta (replaced), dynamic, _source, dynamic_templates, ...
		}
	}
	return out, nil
}

// fixedParams are the field parameters a mapping update cannot change,
// as in OpenSearch (the documents are indexed by them), each with the
// values that mean its default, which an update may state for a field
// that left it unset.
var fixedParams = map[string][]any{
	"analyzer":               {"default", "standard"},
	"normalizer":             {},
	"index":                  {true},
	"doc_values":             {true},
	"store":                  {false},
	"enabled":                {true},
	"index_options":          {},
	"term_vector":            {"no"},
	"similarity":             {"BM25"},
	"format":                 {},
	"scaling_factor":         {},
	"dims":                   {},
	"position_increment_gap": {},
}

// sameParam: an update giving x for a fixed parameter whose current
// value is old (set: present) changes nothing.
func sameParam(old any, set bool, x any, defaults []any) bool {
	if set {
		return fmt.Sprint(old) == fmt.Sprint(x)
	}
	for _, d := range defaults {
		if fmt.Sprint(d) == fmt.Sprint(x) {
			return true
		}
	}
	return false
}

// update: a PUT _mapping of an index, whose fields' fixed parameters
// cannot change; else index creation over its template, whose request may
// override them.
func mergeProps(cur, upd map[string]any, prefix string, update bool) error {
	for name, v := range upd {
		nf, _ := v.(map[string]any)
		of, _ := cur[name].(map[string]any)
		full := name
		if prefix != "" {
			full = prefix + "." + name
		}
		if of == nil || nf == nil {
			cur[name] = v
			continue
		}
		ot, _ := of["type"].(string)
		nt, _ := nf["type"].(string)
		if ot == "" && of["properties"] != nil {
			ot = "object"
		}
		if nt == "" && nf["properties"] != nil {
			nt = "object"
		}
		if ot != "" && nt != "" && ot != nt {
			return esErr(400, "illegal_argument_exception", "mapper [%s] cannot be changed from type [%s] to [%s]", full, ot, nt)
		}
		for k, x := range nf {
			switch k {
			case "properties":
				op, _ := of["properties"].(map[string]any)
				if op == nil {
					op = map[string]any{}
				}
				np, _ := x.(map[string]any)
				if err := mergeProps(op, np, full, update); err != nil {
					return err
				}
				of["properties"] = op
			case "fields":
				// multi-fields are fields: same rules
				ofs, _ := of["fields"].(map[string]any)
				if ofs == nil {
					ofs = map[string]any{}
				}
				nfs, _ := x.(map[string]any)
				if err := mergeProps(ofs, nfs, full, update); err != nil {
					return err
				}
				of["fields"] = ofs
			default:
				if old, set := of[k]; update && fixedParams[k] != nil && !sameParam(old, set, x, fixedParams[k]) {
					was := "default"
					if set {
						was = fmt.Sprint(old)
					}
					return esErr(400, "illegal_argument_exception", "Mapper for [%s] conflicts with existing mapper:\n\tCannot update parameter [%s] from [%s] to [%v]", full, k, was, x)
				}
				of[k] = x
			}
		}
	}
	return nil
}

// ---------------- control-plane access ----------------

// esGetRaw reads a TableES record (nil, 0 if absent).
func (a *esAPI) esGetRaw(ctx context.Context, key string) ([]byte, int64, error) {
	kv, err := a.n.cfg.CP.Get(ctx, TableES, key)
	if errors.Is(err, ErrNotFound) {
		return nil, 0, nil
	}
	if err != nil {
		return nil, 0, err
	}
	return kv.Val, kv.Version, nil
}

// esUpdate read-modify-writes a TableES JSON record by CAS, retrying on
// conflict. f gets nil when absent; returning nil deletes.
func (a *esAPI) esUpdate(ctx context.Context, key string, f func(cur []byte) ([]byte, error)) error {
	cp := a.n.cfg.CP
	for attempt := 0; attempt < 50; attempt++ {
		cur, ver, err := a.esGetRaw(ctx, key)
		if err != nil {
			return err
		}
		nb, err := f(cur)
		if err != nil {
			return err
		}
		if nb == nil {
			if cur == nil {
				return nil
			}
			err = cp.Delete(ctx, TableES, key, ver)
		} else {
			_, err = cp.CAS(ctx, TableES, key, ver, nb)
		}
		if errors.Is(err, ErrCASConflict) {
			continue
		}
		if err == nil && esUpdateBumps(key) {
			// searches resolve names with the nodes' views
			// (viewState): this one's now, the others' at their
			// next poll
			// made: a failed bump is owed (bumpVersion), and this
			// node reloads now either way
			a.n.bumpVersion(ctx)
			err = a.n.reload(ctx)
		}
		return err
	}
	return esErr(503, "unavailable_shards_exception", "too much contention on %s", key)
}

// esList lists TableES records under prefix ("index_template/").
func (a *esAPI) esList(ctx context.Context, prefix string) (map[string][]byte, error) {
	l, err := a.n.cfg.CP.List(ctx, TableES)
	if err != nil {
		return nil, err
	}
	out := map[string][]byte{}
	for _, kv := range l {
		if strings.HasPrefix(kv.Key, prefix) {
			out[strings.TrimPrefix(kv.Key, prefix)] = kv.Val
		}
	}
	return out, nil
}

// aliasSet is the alias record: alias -> index -> properties.
type aliasSet map[string]map[string]map[string]any

func (a *esAPI) loadAliases(ctx context.Context) (aliasSet, int64, error) {
	b, ver, err := a.esGetRaw(ctx, esAliases)
	if err != nil {
		return nil, 0, err
	}
	s := aliasSet{}
	if b != nil {
		decodeJSONNumber(b, &s)
	}
	return s, ver, nil
}

// esMeta is what of TableES name resolution needs: the aliases and the
// data streams.
type esMeta struct {
	aliases aliasSet
	streams map[string]*esDataStream
}

// loadESMeta reads the aliases and the data streams from cp.
func loadESMeta(ctx context.Context, cp ControlPlane) (*esMeta, error) {
	m := &esMeta{aliases: aliasSet{}, streams: map[string]*esDataStream{}}
	kv, err := cp.Get(ctx, TableES, esAliases)
	switch {
	case err == nil:
		decodeJSONNumber(kv.Val, &m.aliases)
	case !errors.Is(err, ErrNotFound):
		return nil, err
	}
	// the data streams only, not the rest of the table (templates,
	// pipelines, security, dashboards' records)
	l, err := cp.ListPrefix(ctx, TableES, "data_stream/")
	if err != nil {
		return nil, err
	}
	for _, kv := range l {
		if name, ok := strings.CutPrefix(kv.Key, "data_stream/"); ok {
			var d esDataStream
			if json.Unmarshal(kv.Val, &d) == nil {
				m.streams[name] = &d
			}
		}
	}
	return m, nil
}

// esUpdateBumps says whether a write of TableES key changes esMeta, and
// so must bump the placement version for every node to reload it.
func esUpdateBumps(key string) bool {
	return key == esAliases || strings.HasPrefix(key, "data_stream/")
}

// viewState is the ES state as of the node's current view, which its poll
// loop keeps current: what a search resolves names with. Reading the
// control plane (state) is a Tube round trip per table, its leader
// perhaps on another machine; a search makes none. Callers only read it:
// it is shared by every request until the view changes.
func (a *esAPI) viewState() *esState {
	v := a.n.curView()
	v.esOnce.Do(func() { v.esSt = stateOf(v, v.es) })
	return v.esSt
}

// stateOf is the ES state of placement v with aliases and data streams m
// (none if m is nil).
func stateOf(v *view, m *esMeta) *esState {
	st := &esState{indices: map[string]*IndexMeta{}, defs: map[string]*esIndexDef{}, aliases: aliasSet{}, streams: map[string]*esDataStream{}}
	for name, im := range v.catalog {
		if im.State == IndexDeleting {
			continue
		}
		st.indices[name] = im
		st.defs[name] = esDef(im)
	}
	if m != nil {
		st.aliases, st.streams = m.aliases, m.streams
	}
	return st
}

// ---------------- the metadata snapshot used to resolve names ----------------

// esState is a consistent-enough snapshot of ES metadata for one request.
type esState struct {
	indices map[string]*IndexMeta // ready ES-visible indexes
	defs    map[string]*esIndexDef
	aliases aliasSet
	streams map[string]*esDataStream
}

type esDataStream struct {
	Name       string   `json:"name"`
	Indices    []string `json:"indices"`
	Generation int      `json:"generation"`
	Template   string   `json:"template"`
	Created    int64    `json:"created"`
	Hidden     bool     `json:"hidden,omitempty"`
}

func (a *esAPI) state(ctx context.Context) (*esState, error) {
	v, err := loadView(ctx, a.n.cfg.CP)
	if err != nil {
		return nil, err
	}
	m, err := loadESMeta(ctx, a.n.cfg.CP)
	if err != nil {
		return nil, err
	}
	return stateOf(v, m), nil
}

// resolveOpts are the index-resolution parameters (OPENSEARCH_DASH_SPEC §1.6).
type resolveOpts struct {
	ignoreUnavailable bool
	allowNoIndices    bool
	open, hidden      bool // expand_wildcards
}

func (q *esReq) resolveOpts(defIgnore, defAllowNo bool) resolveOpts {
	o := resolveOpts{ignoreUnavailable: q.boolParam("ignore_unavailable", defIgnore), allowNoIndices: q.boolParam("allow_no_indices", defAllowNo), open: true}
	if ew := q.param("expand_wildcards"); ew != "" {
		o.open = false
		for _, w := range strings.Split(ew, ",") {
			switch w {
			case "open", "closed":
				o.open = true
			case "hidden":
				o.hidden = true
			case "all":
				o.open, o.hidden = true, true
			}
		}
	}
	return o
}

func (st *esState) aliasHidden(alias string) bool {
	for _, props := range st.aliases[alias] {
		if props["is_hidden"] == true {
			return true
		}
	}
	return false
}

// resolve expands an index expression to concrete index names, sorted.
func (st *esState) resolve(expr string, o resolveOpts) ([]string, error) {
	set := map[string]bool{}
	if expr == "" || expr == "_all" {
		expr = "*"
	}
	wildcards := false
	for _, part := range strings.Split(expr, ",") {
		part = strings.TrimSpace(part)
		if part == "" {
			continue
		}
		if strings.HasPrefix(part, "-") && len(set) > 0 {
			pat := part[1:]
			for n := range set {
				if esGlob(pat, n) {
					delete(set, n)
				}
			}
			continue
		}
		if part == "_all" {
			part = "*"
		}
		if strings.Contains(part, "*") {
			wildcards = true
			dotOK := strings.HasPrefix(part, ".")
			for n, d := range st.defs {
				if esGlob(part, n) && (dotOK || !strings.HasPrefix(n, ".")) && o.open && (o.hidden || !d.hidden()) {
					set[n] = true
				}
			}
			for al, idx := range st.aliases {
				if esGlob(part, al) && (dotOK || !strings.HasPrefix(al, ".")) && o.open && (o.hidden || !st.aliasHidden(al)) {
					for n := range idx {
						if st.defs[n] != nil {
							set[n] = true
						}
					}
				}
			}
			for name, ds := range st.streams {
				if esGlob(part, name) && (dotOK || !strings.HasPrefix(name, ".")) && o.open && (o.hidden || !ds.Hidden) {
					for _, n := range ds.Indices {
						if st.defs[n] != nil {
							set[n] = true
						}
					}
				}
			}
			continue
		}
		switch {
		case st.defs[part] != nil:
			set[part] = true
		case st.aliases[part] != nil:
			for n := range st.aliases[part] {
				if st.defs[n] != nil {
					set[n] = true
				}
			}
		case st.streams[part] != nil:
			for _, n := range st.streams[part].Indices {
				if st.defs[n] != nil {
					set[n] = true
				}
			}
		default:
			if !o.ignoreUnavailable {
				return nil, indexNotFound(part)
			}
		}
	}
	if len(set) == 0 && wildcards && !o.allowNoIndices {
		return nil, indexNotFound(expr)
	}
	return sortedStrings(set), nil
}

// aliasFilters gives, for each index of expr (as resolve resolves it)
// reached only through aliases that have a filter, those filters or'd: as
// in OpenSearch, an index named itself (or by a wildcard matching it), or
// through an alias without a filter, is searched whole.
func (st *esState) aliasFilters(expr string, o resolveOpts) map[string][]byte {
	if len(st.aliases) == 0 {
		return nil
	}
	whole := map[string]bool{}
	filters := map[string][]any{}
	via := func(al string) {
		for n, props := range st.aliases[al] {
			if st.defs[n] == nil {
				continue
			}
			if f := props["filter"]; f != nil {
				filters[n] = append(filters[n], f)
			} else {
				whole[n] = true
			}
		}
	}
	stream := func(ds *esDataStream) {
		for _, n := range ds.Indices {
			whole[n] = true
		}
	}
	if expr == "" || expr == "_all" {
		expr = "*"
	}
	for _, part := range strings.Split(expr, ",") {
		part = strings.TrimSpace(part)
		if part == "" || strings.HasPrefix(part, "-") {
			continue
		}
		if part == "_all" {
			part = "*"
		}
		if strings.Contains(part, "*") {
			dotOK := strings.HasPrefix(part, ".")
			for n, d := range st.defs {
				if esGlob(part, n) && (dotOK || !strings.HasPrefix(n, ".")) && (o.hidden || !d.hidden()) {
					whole[n] = true
				}
			}
			for al := range st.aliases {
				if esGlob(part, al) && (dotOK || !strings.HasPrefix(al, ".")) && (o.hidden || !st.aliasHidden(al)) {
					via(al)
				}
			}
			for name, ds := range st.streams {
				if esGlob(part, name) && (dotOK || !strings.HasPrefix(name, ".")) && (o.hidden || !ds.Hidden) {
					stream(ds)
				}
			}
			continue
		}
		switch {
		case st.defs[part] != nil:
			whole[part] = true
		case st.aliases[part] != nil:
			via(part)
		case st.streams[part] != nil:
			stream(st.streams[part])
		}
	}
	var out map[string][]byte
	for n, fs := range filters {
		if whole[n] {
			continue
		}
		var f any = fs[0]
		if len(fs) > 1 {
			f = map[string]any{"bool": map[string]any{"should": fs, "minimum_should_match": 1}}
		}
		b, err := json.Marshal(f)
		if err != nil {
			continue
		}
		if out == nil {
			out = map[string][]byte{}
		}
		out[n] = b
	}
	return out
}

// writeTarget resolves the target of a write: a concrete index, an alias's
// write index, or a data stream's write index. "" with no error means the
// name is free (auto-create).
func (st *esState) writeTarget(name string, requireAlias bool) (string, bool, error) {
	if idx := st.aliases[name]; idx != nil {
		var cands []string
		var write string
		for n, props := range idx {
			if st.defs[n] == nil {
				continue
			}
			cands = append(cands, n)
			if props["is_write_index"] == true {
				write = n
			}
		}
		if write == "" && len(cands) == 1 {
			if props := idx[cands[0]]; props["is_write_index"] != false {
				write = cands[0]
			}
		}
		if write == "" {
			return "", false, esErr(400, "illegal_argument_exception",
				"no write index is defined for alias [%s]. The write index may be explicitly disabled using is_write_index=false or the alias points to multiple indices without one being designated as a write index", name)
		}
		return write, false, nil
	}
	if requireAlias {
		return "", false, esErr(404, "index_not_found_exception",
			"no such index [%s] and [require_alias] request flag is [true] and [%s] is not an alias", name, name).
			with("index", name).with("index_uuid", "_na_")
	}
	if ds := st.streams[name]; ds != nil && len(ds.Indices) > 0 {
		w := ds.Indices[len(ds.Indices)-1]
		if st.defs[w] == nil {
			// gone, or not in this (perhaps older) state yet
			return "", true, indexNotFound(w)
		}
		return w, true, nil
	}
	if st.defs[name] != nil {
		return name, false, nil
	}
	return "", false, nil
}

// ---------------- index creation ----------------

func validESIndexName(name string) *esError {
	if err := ValidIndexName(name); err != nil {
		reason := strings.TrimPrefix(err.Error(), "brief: ")
		return esErr(400, "invalid_index_name_exception", "Invalid index name [%s], %s", name, reason).with("index", name).with("index_uuid", "_na_")
	}
	return nil
}

// createIndex creates an ES index with the given definition. Aliases in
// the request are added after the index is ready.
func (a *esAPI) createIndex(ctx context.Context, name string, def *esIndexDef, aliases map[string]any) error {
	if e := validESIndexName(name); e != nil {
		return e
	}
	st, err := a.state(ctx)
	if err != nil {
		return err
	}
	if st.aliases[name] != nil || st.streams[name] != nil {
		return esErr(400, "invalid_index_name_exception", "Invalid index name [%s], already exists as alias", name).with("index", name)
	}
	if m := st.indices[name]; m != nil {
		return esErr(400, "resource_already_exists_exception", "index [%s/%s] already exists", name, m.UUID).with("index", name).with("index_uuid", m.UUID)
	}
	if e := checkTranslogSettings(def.Settings); e != nil {
		return e
	}
	if e := knnPrepareIndex(def); e != nil { // knn_vector mappings, index.knn (os_knn.go)
		return e
	}
	if e := checkAnalyzers(def.Mappings); e != nil { // es_analyzer.go
		return e
	}
	shards := 1
	if s := def.Settings["index.number_of_shards"]; s != "" {
		n, err := strconv.Atoi(s)
		if err != nil || !ValidShardCount(n) {
			return esErr(400, "illegal_argument_exception", "Failed to parse value [%s] for setting [index.number_of_shards]: Brief needs a power of two in [1, %d]", s, MaxShards)
		}
		shards = n
	}
	if def.Settings["index.number_of_replicas"] == "" {
		def.Settings["index.number_of_replicas"] = "1"
	}
	if limit := def.Settings["index.mapping.total_fields.limit"]; limit != "" {
		if n, err := strconv.Atoi(limit); err == nil && len(esFieldTable(def.Mappings)) > n {
			return esErr(400, "illegal_argument_exception", "Limit of total fields [%d] has been exceeded", n)
		}
	}
	b, err := json.Marshal(def)
	if err != nil {
		return err
	}
	err = a.n.CreateIndex(ctx, IndexSpec{Name: name, Shards: shards, ES: b, AllField: def.Settings["index.brief.all_field"] == "true"})
	if errors.Is(err, ErrIndexExists) {
		var cur IndexMeta
		uuid := "_na_"
		if _, e := GetRecord(ctx, a.n.cfg.CP, TableCatalog, name, &cur); e == nil {
			uuid = cur.UUID
		}
		return esErr(400, "resource_already_exists_exception", "index [%s/%s] already exists", name, uuid).with("index", name).with("index_uuid", uuid)
	}
	if err != nil {
		return err
	}
	if len(aliases) > 0 {
		var acts []any
		for al, props := range aliases {
			p, _ := props.(map[string]any)
			add := map[string]any{"index": name, "alias": al}
			for k, v := range p {
				add[k] = v
			}
			acts = append(acts, map[string]any{"add": add})
		}
		if err := a.applyAliasActions(ctx, acts); err != nil {
			return err
		}
	}
	return nil
}

// updateIndexDef CASes an index's ES definition.
func (a *esAPI) updateIndexDef(ctx context.Context, name string, f func(d *esIndexDef) error) error {
	_, err := UpdateRecord(ctx, a.n.cfg.CP, TableCatalog, name, func(old *IndexMeta) (*IndexMeta, error) {
		if old == nil || old.State == IndexDeleting {
			return nil, indexNotFound(name)
		}
		d := esDef(old)
		if err := f(d); err != nil {
			return nil, err
		}
		b, err := json.Marshal(d)
		if err != nil {
			return nil, err
		}
		if bytes.Equal(b, old.ES) {
			return nil, ErrNoChange
		}
		m := *old
		m.ES = b
		return &m, nil
	})
	if errors.Is(err, ErrNoChange) {
		return nil
	}
	if err != nil {
		return err
	}
	a.n.bumpVersion(ctx)
	return a.n.reload(ctx)
}

// ---------------- aliases ----------------

// applyAliasActions applies _aliases actions as ONE CAS of the alias
// record (OPENSEARCH_DASH_SPEC §3.7): all or nothing. remove_index marks indexes
// deleting first; the resolver skips them.
func (a *esAPI) applyAliasActions(ctx context.Context, actions []any) error {
	st, err := a.state(ctx)
	if err != nil {
		return err
	}
	type act struct {
		kind  string
		idx   []string
		alias []string
		props map[string]any
		must  bool
	}
	var acts []act
	strs := func(m map[string]any, one, many string) []string {
		var r []string
		if s, ok := m[one].(string); ok {
			r = append(r, s)
		}
		if l, ok := m[many].([]any); ok {
			for _, x := range l {
				if s, ok := x.(string); ok {
					r = append(r, s)
				}
			}
		}
		return r
	}
	for _, raw := range actions {
		am, _ := raw.(map[string]any)
		if len(am) != 1 {
			return esErr(400, "illegal_argument_exception", "an alias action must have exactly one of add, remove, remove_index")
		}
		for kind, v := range am {
			m, _ := v.(map[string]any)
			if m == nil {
				return esErr(400, "illegal_argument_exception", "[%s] action body must be an object", kind)
			}
			x := act{kind: kind, must: m["must_exist"] == true}
			idxExpr := strs(m, "index", "indices")
			for _, e := range idxExpr {
				r, err := st.resolve(e, resolveOpts{open: true, hidden: true, allowNoIndices: true})
				if err != nil {
					return err
				}
				x.idx = append(x.idx, r...)
			}
			x.alias = strs(m, "alias", "aliases")
			x.props = map[string]any{}
			for k, pv := range m {
				switch k {
				case "is_write_index", "is_hidden", "filter", "routing", "index_routing", "search_routing":
					x.props[k] = pv
				}
			}
			switch kind {
			case "add", "remove":
				if len(x.idx) == 0 || len(x.alias) == 0 {
					return esErr(400, "action_request_validation_exception", "Validation Failed: 1: [index/indices] and [alias/aliases] are required;")
				}
			case "remove_index":
				for _, n := range idxExpr {
					if st.defs[n] == nil {
						return indexNotFound(n)
					}
				}
			default:
				return esErr(400, "parsing_exception", "unknown alias action [%s]", kind)
			}
			acts = append(acts, x)
		}
	}
	// an add is checked against the indices left once the request's
	// remove_index actions are done, wherever they come in it (as
	// OpenSearch does: an index can become an alias of the same name)
	removed := map[string]bool{}
	for _, x := range acts {
		if x.kind == "remove_index" {
			for _, n := range x.idx {
				removed[n] = true
			}
		}
	}
	var removeIdx []string
	err = a.esUpdate(ctx, esAliases, func(cur []byte) ([]byte, error) {
		set := aliasSet{}
		if cur != nil {
			decodeJSONNumber(cur, &set)
		}
		removeIdx = nil
		for _, x := range acts {
			switch x.kind {
			case "add":
				for _, al := range x.alias {
					if st.defs[al] != nil && !removed[al] {
						uuid := "_na_"
						if m := st.indices[al]; m != nil {
							uuid = m.UUID
						}
						return nil, esErr(400, "invalid_alias_name_exception", "Invalid alias name [%s]: an index or data stream exists with the same name as the alias", al).
							with("index", al).with("index_uuid", uuid)
					}
					if x.props["is_write_index"] == true && len(x.idx) > 1 {
						return nil, esErr(400, "illegal_state_exception", "alias [%s] has more than one write index [%s]", al, strings.Join(x.idx, ","))
					}
					for _, n := range x.idx {
						if set[al] == nil {
							set[al] = map[string]map[string]any{}
						}
						// each index its own copy: is_write_index is
						// deleted from one below
						set[al][n] = maps.Clone(x.props)
						if x.props["is_write_index"] == true {
							for other := range set[al] {
								if other != n && set[al][other]["is_write_index"] == true {
									delete(set[al][other], "is_write_index")
								}
							}
						}
					}
				}
			case "remove":
				for _, al := range x.alias {
					found := false
					for _, n := range x.idx {
						for name := range set {
							if esGlob(al, name) && set[name][n] != nil {
								delete(set[name], n)
								if len(set[name]) == 0 {
									delete(set, name)
								}
								found = true
							}
						}
					}
					if !found && x.must {
						return nil, esErr(404, "aliases_not_found_exception", "aliases [%s] missing", al).with("resource.type", "aliases").with("resource.id", al)
					}
				}
			case "remove_index":
				removeIdx = append(removeIdx, x.idx...)
				for name := range set {
					for _, n := range x.idx {
						delete(set[name], n)
					}
					if len(set[name]) == 0 {
						delete(set, name)
					}
				}
			}
		}
		return json.Marshal(set)
	})
	if err != nil {
		return err
	}
	for _, n := range removeIdx {
		if err := a.deleteIndexES(ctx, n); err != nil {
			return err
		}
	}
	return nil
}

// deleteIndexES deletes an index and drops it from aliases and streams.
func (a *esAPI) deleteIndexES(ctx context.Context, name string) error {
	err := a.n.DeleteIndex(ctx, name)
	if errors.Is(err, ErrNotFound) {
		return indexNotFound(name)
	}
	if err != nil {
		return err
	}
	a.esUpdate(ctx, esAliases, func(cur []byte) ([]byte, error) {
		set := aliasSet{}
		if cur != nil {
			decodeJSONNumber(cur, &set)
		}
		changed := false
		for al, idx := range set {
			if idx[name] != nil {
				delete(idx, name)
				changed = true
				if len(idx) == 0 {
					delete(set, al)
				}
			}
		}
		if !changed {
			return cur, nil
		}
		return json.Marshal(set)
	})
	return nil
}

// ---------------- templates ----------------

// matchTemplate returns the composed (settings, mappings, aliases,
// data_stream) for a new index name from the highest-priority composable
// template, or nil.
func (a *esAPI) matchTemplate(ctx context.Context, name string) (map[string]any, string, error) {
	tpls, err := a.esList(ctx, "index_template/")
	if err != nil {
		return nil, "", err
	}
	var best map[string]any
	bestName, bestPri := "", -1<<62
	for tname, b := range tpls {
		var t map[string]any
		if decodeJSONNumber(b, &t) != nil {
			continue
		}
		matched := false
		for _, p := range asList(t["index_patterns"]) {
			if s, ok := p.(string); ok && esGlob(s, name) {
				matched = true
			}
		}
		if !matched {
			continue
		}
		pri, _ := strconv.Atoi(scalarString(t["priority"]))
		if pri > bestPri || pri == bestPri && tname < bestName {
			best, bestName, bestPri = t, tname, pri
		}
	}
	if best == nil {
		return nil, "", nil
	}
	resolved, err := a.composeTemplate(ctx, best)
	return resolved, bestName, err
}

// composeTemplate merges component templates (in order) and the
// template's own "template" section.
func (a *esAPI) composeTemplate(ctx context.Context, t map[string]any) (map[string]any, error) {
	out := map[string]any{"settings": map[string]any{}, "mappings": map[string]any{}, "aliases": map[string]any{}}
	merge := func(tpl map[string]any) error {
		if s, ok := tpl["settings"].(map[string]any); ok {
			fs := flattenSettings(out["settings"].(map[string]any))
			for k, v := range flattenSettings(s) {
				fs[k] = v
			}
			m := map[string]any{}
			for k, v := range fs {
				m[k] = v
			}
			out["settings"] = m
		}
		if mp, ok := tpl["mappings"].(map[string]any); ok {
			out["mappings"] = overlayMappings(out["mappings"].(map[string]any), mp)
		}
		if al, ok := tpl["aliases"].(map[string]any); ok {
			for k, v := range al {
				out["aliases"].(map[string]any)[k] = v
			}
		}
		return nil
	}
	for _, c := range asList(t["composed_of"]) {
		name, _ := c.(string)
		if name == "" {
			continue
		}
		b, _, err := a.esGetRaw(ctx, "component_template/"+name)
		if err != nil {
			return nil, err
		}
		var ct map[string]any
		if b != nil && decodeJSONNumber(b, &ct) == nil {
			if tpl, ok := ct["template"].(map[string]any); ok {
				if err := merge(tpl); err != nil {
					return nil, err
				}
			}
		}
	}
	if tpl, ok := t["template"].(map[string]any); ok {
		if err := merge(tpl); err != nil {
			return nil, err
		}
	}
	if ds, ok := t["data_stream"]; ok && ds != nil {
		out["data_stream"] = ds
	}
	return out, nil
}

// autoCreate creates a missing write target: a data stream when a
// data_stream template matches, else an index shaped by any matching
// template (dynamic mapping otherwise). It returns the concrete index.
func (a *esAPI) autoCreate(ctx context.Context, name string) (string, error) {
	if e := validESIndexName(name); e != nil {
		return "", e
	}
	tpl, tname, err := a.matchTemplate(ctx, name)
	if err != nil {
		return "", err
	}
	if tpl != nil && tpl["data_stream"] != nil {
		if err := a.createDataStream(ctx, name); err != nil {
			var ee *esError
			if !errors.As(err, &ee) || ee.Type != "resource_already_exists_exception" {
				return "", err
			}
		}
		st, err := a.state(ctx)
		if err != nil {
			return "", err
		}
		t, _, err := st.writeTarget(name, false)
		return t, err
	}
	def := &esIndexDef{Mappings: map[string]any{}, Settings: map[string]string{}}
	var aliases map[string]any
	if tpl != nil {
		def.Mappings, _ = tpl["mappings"].(map[string]any)
		if s, ok := tpl["settings"].(map[string]any); ok {
			def.Settings = flattenSettings(s)
		}
		aliases, _ = tpl["aliases"].(map[string]any)
		_ = tname
	}
	if def.Mappings == nil {
		def.Mappings = map[string]any{}
	}
	err = a.createIndex(ctx, name, def, aliases)
	var ee *esError
	if errors.As(err, &ee) && ee.Type == "resource_already_exists_exception" {
		err = nil // a racing writer created it
	}
	return name, err
}

// createDataStream creates data stream name and its first backing index.
func (a *esAPI) createDataStream(ctx context.Context, name string) error {
	return a.createDataStreamAs(ctx, name, false)
}

// dsBackingIndex names generation gen of data stream name: ES 9 puts the
// creation date in it (.ds-<name>-<yyyy.MM.dd>-<gen>), OpenSearch does
// not (DataStream.getDefaultBackingIndexName: .ds-<name>-<gen>).
func dsBackingIndex(name string, gen int, os bool) string {
	if os {
		return fmt.Sprintf(".ds-%s-%06d", name, gen)
	}
	return fmt.Sprintf(".ds-%s-%s-%06d", name, time.Now().UTC().Format("2006.01.02"), gen)
}

// createDataStreamAs is createDataStream naming the backing index for
// the OpenSearch dialect when os is true.
func (a *esAPI) createDataStreamAs(ctx context.Context, name string, os bool) error {
	tpl, tname, err := a.matchTemplate(ctx, name)
	if err != nil {
		return err
	}
	if tpl == nil || tpl["data_stream"] == nil {
		return esErr(400, "illegal_argument_exception", "no matching index template with a data stream template found for data stream [%s]", name)
	}
	if b, _, _ := a.esGetRaw(ctx, "data_stream/"+name); b != nil {
		return esErr(400, "resource_already_exists_exception", "data_stream [%s] already exists", name)
	}
	backing := dsBackingIndex(name, 1, os)
	def := &esIndexDef{Mappings: map[string]any{}, Settings: map[string]string{}, DataStream: name}
	def.Mappings, _ = tpl["mappings"].(map[string]any)
	if def.Mappings == nil {
		def.Mappings = map[string]any{}
	}
	if s, ok := tpl["settings"].(map[string]any); ok {
		def.Settings = flattenSettings(s)
	}
	def.Settings["index.hidden"] = "true"
	props, _ := def.Mappings["properties"].(map[string]any)
	if props == nil {
		props = map[string]any{}
		def.Mappings["properties"] = props
	}
	if props["@timestamp"] == nil {
		props["@timestamp"] = map[string]any{"type": "date"}
	}
	if err := a.createIndex(ctx, backing, def, nil); err != nil {
		var ee *esError
		if !errors.As(err, &ee) || ee.Type != "resource_already_exists_exception" {
			return err
		}
	}
	hidden := false
	if dsm, ok := tpl["data_stream"].(map[string]any); ok && dsm["hidden"] == true {
		hidden = true
	}
	ds := &esDataStream{Name: name, Indices: []string{backing}, Generation: 1, Template: tname, Created: time.Now().UnixMilli(), Hidden: hidden}
	created := false
	err = a.esUpdate(ctx, "data_stream/"+name, func(cur []byte) ([]byte, error) {
		if cur != nil {
			return nil, esErr(400, "resource_already_exists_exception", "data_stream [%s] already exists", name)
		}
		created = true
		return json.Marshal(ds)
	})
	if err != nil {
		return err
	}
	_ = created
	return nil
}

// canonicalMappings is mappings as ES serializes them: dynamic as a
// string, no "type":"object" on an object that has properties
// (capture: index template simulation), and an empty properties
// rendered as "type":"object" (ES 9.5.0 and OpenSearch 3.10.1 agree on
// all of this). m is not modified.
func canonicalMappings(m map[string]any) map[string]any {
	if m == nil {
		return nil
	}
	var walk func(v map[string]any, field bool) map[string]any
	walk = func(v map[string]any, field bool) map[string]any {
		out := make(map[string]any, len(v))
		for k, x := range v {
			switch {
			case k == "dynamic":
				if b, ok := x.(bool); ok {
					x = strconv.FormatBool(b)
				}
			case k == "properties":
				if props, ok := x.(map[string]any); ok {
					np := make(map[string]any, len(props))
					for name, f := range props {
						if fm, ok := f.(map[string]any); ok {
							np[name] = walk(fm, true)
						} else {
							np[name] = f
						}
					}
					x = np
				}
			}
			out[k] = x
		}
		if props, ok := out["properties"].(map[string]any); ok && len(props) == 0 {
			// an empty object: ES 9.5 and OpenSearch 3.10 both give
			// {"type":"object"} for a field, and nothing at the root
			delete(out, "properties")
			if field && out["type"] == nil {
				out["type"] = "object"
			}
		}
		if field && out["type"] == "object" && out["properties"] != nil {
			delete(out, "type")
		}
		return out
	}
	return walk(m, false)
}

// overlayMappings composes template mappings as ES does (capture: the
// data-quality templates): a later template's field replaces an earlier
// one of another type outright; objects present in both merge field by
// field; other top-level keys are replaced.
func overlayMappings(cur, upd map[string]any) map[string]any {
	out := make(map[string]any, len(cur)+len(upd))
	for k, v := range cur {
		out[k] = v
	}
	for k, v := range upd {
		if k == "properties" {
			cp, _ := out[k].(map[string]any)
			up, _ := v.(map[string]any)
			out[k] = overlayProps(cp, up)
			continue
		}
		out[k] = v
	}
	return out
}

func overlayProps(cur, upd map[string]any) map[string]any {
	out := make(map[string]any, len(cur)+len(upd))
	for k, v := range cur {
		out[k] = v
	}
	isObject := func(f map[string]any) bool {
		t, _ := f["type"].(string)
		return f["properties"] != nil && (t == "" || t == "object")
	}
	for k, v := range upd {
		nf, _ := v.(map[string]any)
		of, _ := out[k].(map[string]any)
		if nf != nil && of != nil && isObject(nf) && isObject(of) {
			out[k] = overlayMappings(of, nf)
			continue
		}
		out[k] = v
	}
	return out
}

// ---- the OpenSearch dialect (OPENSEARCH_DASH_SPEC §3.2, §4.3, §7) ----

// osVersionID is OpenSearch's numeric id for version v ("3.11.0"), as
// index.version.created carries it: Version.java's
// major*1e6 + minor*1e4 + revision*100 + 99 (a release build), XORed
// with MASK 0x08000000 to tell it from an Elasticsearch id.
func osVersionID(v string) string {
	var p [3]int
	for i, s := range strings.SplitN(v, ".", 3) {
		n, _ := strconv.Atoi(s)
		p[i] = n
	}
	id := p[0]*1000000 + p[1]*10000 + p[2]*100 + 99
	return strconv.Itoa(id ^ 0x08000000)
}

// osIndexSettings rewrites an index's flat settings (as indexSettingsOut
// builds them) to OpenSearch's: its version id in index.version.created,
// and index.replication.type, which OpenSearch always reports (DOCUMENT
// unless segment replication was asked for). Everything else
// (number_of_replicas, auto_expand_replicas as given, creation_date,
// provided_name, uuid) is the same in both products.
func osIndexSettings(s map[string]string) {
	s["index.version.created"] = osVersionID(OSVersion)
	if s["index.replication.type"] == "" {
		s["index.replication.type"] = "DOCUMENT"
	}
}

// osMappings renders mappings as OpenSearch 3.x does. For everything OSD
// sends (the .kibana_<N> mapping) that is exactly ES 9's canonical form:
// checked against test_vectors/os_meta/kibana_1_mappings.json.
func osMappings(m map[string]any) map[string]any { return canonicalMappings(m) }

// osMetaCaps is OpenSearch 3.10.1's _field_caps entry for each metadata
// field. ES-only metadata fields (_tier, _index_mode, ...) are absent.
var osMetaCaps = map[string]struct {
	typ                    string
	searchable, aggregable bool
}{
	"_data_stream_timestamp": {"_data_stream_timestamp", false, false},
	"_doc_count":             {"long", false, false},
	"_feature":               {"_feature", false, false},
	"_field_names":           {"_field_names", true, false},
	"_id":                    {"_id", true, true},
	"_ignored":               {"_ignored", true, false},
	"_index":                 {"_index", true, true},
	"_nested_path":           {"_nested_path", true, false},
	"_routing":               {"_routing", true, false},
	"_seq_no":                {"_seq_no", true, true},
	"_source":                {"_source", false, false},
	"_version":               {"_version", false, false},
}

// osFieldCapsParams rejects the _field_caps parameters OpenSearch does
// not have, with its message (RestFieldCapabilitiesAction; its "did you
// mean" suggestion for filters). It is nil in the ES dialect.
func osFieldCapsParams(q *esReq) error {
	if !q.os {
		return nil
	}
	for _, p := range []string{"include_empty_fields", "filters"} {
		if _, ok := q.params[p]; !ok {
			continue
		}
		hint := ""
		if p == "filters" {
			hint = " -> did you mean [filter_path]?"
		}
		return esErr(400, "illegal_argument_exception", "request [%s] contains unrecognized parameter: [%s]%s", q.r.URL.Path, p, hint)
	}
	return nil
}

// osFieldCaps reshapes the "fields" object of an ES-dialect _field_caps
// response in place to OpenSearch's: no metadata_field or inference
// keys, and the metadata fields OpenSearch has, with its capabilities.
func osFieldCaps(fields map[string]any) {
	for f, v := range fields {
		if _, isMeta := esMetaCaps[f]; isMeta {
			c, ok := osMetaCaps[f]
			if !ok {
				delete(fields, f)
				continue
			}
			fields[f] = map[string]any{c.typ: map[string]any{"type": c.typ, "searchable": c.searchable, "aggregatable": c.aggregable}}
			continue
		}
		types, _ := v.(map[string]any)
		for _, tc := range types {
			if c, ok := tc.(map[string]any); ok {
				delete(c, "metadata_field")
				delete(c, "inference")
			}
		}
	}
}

// osDataStream is one entry of GET /_data_stream as OpenSearch gives it
// (GetDataStreamAction): no hidden, system, allow_custom_routing,
// replicated, ilm_policy or _meta. ds is not modified.
func osDataStream(ds map[string]any) map[string]any {
	out := map[string]any{}
	for _, k := range []string{"name", "timestamp_field", "indices", "generation", "status", "template"} {
		if v, ok := ds[k]; ok {
			out[k] = v
		}
	}
	return out
}
