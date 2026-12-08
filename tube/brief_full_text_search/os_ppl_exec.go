package brief

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"math"
	"path"
	"regexp"
	"sort"
	"strconv"
	"strings"
	"time"
	"unicode/utf16"
)

// PPL execution: an index's mapping becomes a table schema the way the
// opensearch-sql plugin builds it, its documents become rows, and each
// command maps the table to a new one, evaluated in Go over the scanned
// documents.

type pplCol struct {
	name string
	typ  string
	esT  string // the mapping type (the viz format's metadata)
	sub  bool   // a flattened sub-field of an object column
	meta bool   // _id, _index, ...
}

type pplSchema struct {
	cols []pplCol
	src  string // the query, for error positions
	// aliases of a join's sides: a name "<alias>.f" is the column
	// <prefix>f, else f
	aliases map[string]string
}

type pplTable struct {
	pplSchema
	rows [][]any
	// implicit: no command chose the columns yet; the response drops
	// metadata fields, and sub-fields whose object column is present.
	implicit bool
	sorted   bool // a sort set the row order
}

func (s *pplSchema) find(name string) int {
	if i := s.exact(name); i >= 0 {
		return i
	}
	if a, rest, ok := strings.Cut(name, "."); ok && s.aliases != nil {
		if pre, ok := s.aliases[a]; ok {
			if pre != "" {
				if i := s.exact(pre + rest); i >= 0 {
					return i
				}
			}
			return s.exact(rest)
		}
	}
	return -1
}

func (s *pplSchema) exact(name string) int {
	for i, c := range s.cols {
		if c.name == name {
			return i
		}
	}
	return -1
}

func (s *pplSchema) lookup(name string, pos int) (int, error) {
	if i := s.find(name); i >= 0 {
		return i, nil
	}
	return -1, s.fieldNotFound(name, pos)
}

// fieldNotFound is the plugin's FIELD_NOT_FOUND error, with its
// "did you mean" guess.
func (s *pplSchema) fieldNotFound(name string, pos int) error {
	var avail []any
	best, bestD := "", math.MaxInt
	for _, c := range s.cols {
		avail = append(avail, c.name)
		if c.meta {
			continue
		}
		// OpenSearch 3.10.1 suggests the first closest field within an
		// edit distance of 4
		d := pplLevenshtein(name, c.name)
		if d < bestD && d <= 4 {
			best, bestD = c.name, d
		}
	}
	reason := fmt.Sprintf("Field [%s] not found.", name)
	e := &pplError{status: 400, typ: "IllegalArgumentException", reason: reason, details: reason, code: "FIELD_NOT_FOUND",
		context: obsObj{{"stage_description", "Parsing and validating the query"}, {"stage", "analyzing"},
			{"requested_field", name}, {"available_fields", avail},
			{"query_pos", obsObj{{"column", pos}, {"line", 1}}}},
		location: []string{"while preparing and validating the query plan"}}
	if best != "" {
		e.suggestion = "Did you mean: " + best
	}
	return e
}

func pplLevenshtein(a, b string) int {
	prev := make([]int, len(b)+1)
	cur := make([]int, len(b)+1)
	for j := range prev {
		prev[j] = j
	}
	for i := 1; i <= len(a); i++ {
		cur[0] = i
		for j := 1; j <= len(b); j++ {
			c := 1
			if a[i-1] == b[j-1] {
				c = 0
			}
			cur[j] = min(prev[j]+1, cur[j-1]+1, prev[j-1]+c)
		}
		prev, cur = cur, prev
	}
	return prev[len(b)]
}

// ---------------- Java HashMap order ----------------

// pplJavaHash is Java's String.hashCode.
func pplJavaHash(s string) int32 {
	var h int32
	for _, u := range utf16.Encode([]rune(s)) {
		h = 31*h + int32(u)
	}
	return h
}

// pplHashOrder is the iteration order of a java.util.HashMap the keys
// were put into one by one, in the given order: by bucket, then insertion
// (the plugin keeps index fields in a HashMap).
func pplHashOrder(keys []string) []string {
	n := 16
	for float64(len(keys)) > float64(n)*0.75 {
		n *= 2
	}
	buckets := make([][]string, n)
	for _, k := range keys {
		h := uint32(pplJavaHash(k))
		h ^= h >> 16
		b := int(h & uint32(n-1))
		buckets[b] = append(buckets[b], k)
	}
	var out []string
	for _, b := range buckets {
		out = append(out, b...)
	}
	return out
}

// ---------------- mapping types ----------------

func pplTypeOf(f map[string]any) string {
	t, _ := f["type"].(string)
	switch t {
	case "text", "keyword", "match_only_text", "constant_keyword", "wildcard", "search_as_you_type":
		return "string"
	case "long", "unsigned_long":
		return "bigint"
	case "integer":
		return "int"
	case "short":
		return "smallint"
	case "byte":
		return "tinyint"
	case "double", "scaled_float":
		return "double"
	case "float", "half_float":
		return "float"
	case "boolean":
		return "boolean"
	case "date", "date_nanos":
		return pplDateKind(scalarString(f["format"]))
	case "ip":
		return "ip"
	case "geo_point":
		return "geo_point"
	case "binary":
		return "binary"
	case "nested":
		return "array"
	case "", "object", "flat_object":
		return "struct"
	}
	return "undefined"
}

// pplDateKind: a date field whose formats all hold only a date is a DATE,
// only a time a TIME; others are TIMESTAMP.
func pplDateKind(format string) string {
	if format == "" {
		return "timestamp"
	}
	dates, times := 0, 0
	fs := strings.Split(format, "||")
	for _, f := range fs {
		switch f {
		case "date", "strict_date", "basic_date", "year_month_day", "strict_year_month_day", "yyyy-MM-dd", "yyyy/MM/dd", "dd-MM-yyyy", "MM/dd/yyyy", "yyyyMMdd":
			dates++
		case "time", "strict_time", "hour_minute_second", "strict_hour_minute_second", "HH:mm:ss", "time_no_millis", "strict_time_no_millis":
			times++
		}
	}
	switch {
	case dates == len(fs):
		return "date"
	case times == len(fs):
		return "time"
	}
	return "timestamp"
}

// pplVizType is the viz format's name for a column type.
func pplVizType(c pplCol) string {
	switch c.typ {
	case "string":
		if c.esT == "text" {
			return "text"
		}
		return "keyword"
	case "int":
		return "integer"
	case "bigint":
		return "long"
	case "smallint":
		return "short"
	case "tinyint":
		return "byte"
	case "struct":
		return "object"
	case "array":
		return "nested"
	}
	return c.typ
}

// pplField describes one mapped field: its type and, for objects, its
// properties.
type pplFieldDef struct {
	typ   string
	esT   string
	props map[string]any
	alias string // an alias's target path
}

func pplFieldDefOf(f map[string]any) pplFieldDef {
	esT, _ := f["type"].(string)
	d := pplFieldDef{typ: pplTypeOf(f), esT: esT}
	if p, ok := f["properties"].(map[string]any); ok {
		d.props = p
	}
	if esT == "alias" {
		d.alias, _ = f["path"].(string)
	}
	return d
}

func pplSortedKeys(m map[string]any) []string {
	ks := make([]string, 0, len(m))
	for k := range m {
		ks = append(ks, k)
	}
	sort.Strings(ks)
	return ks
}

// pplIndexSchema is the plugin's row type for indices with these
// mappings: top-level fields in HashMap order, each object followed by
// its flattened sub-fields; then the metadata fields; then aliases.
func pplIndexSchema(mappings []map[string]any) ([]pplCol, map[string]pplFieldDef) {
	return pplIndexSchemaX(mappings, false)
}

// pplIndexSchemaX: describe lists aliases in place, in HashMap order.
func pplIndexSchemaX(mappings []map[string]any, aliasInPlace bool) ([]pplCol, map[string]pplFieldDef) {
	props := map[string]any{}
	for _, m := range mappings {
		p, _ := m["properties"].(map[string]any)
		for k, v := range p {
			if _, ok := props[k]; !ok {
				props[k] = v
			}
		}
	}
	defs := map[string]pplFieldDef{}
	var cols, aliases []pplCol
	var addSubs func(prefix string, p map[string]any)
	addSubs = func(prefix string, p map[string]any) {
		for _, k := range pplSortedKeys(p) {
			fm, _ := p[k].(map[string]any)
			d := pplFieldDefOf(fm)
			name := prefix + "." + k
			defs[name] = d
			cols = append(cols, pplCol{name: name, typ: d.typ, esT: d.esT, sub: true})
			if d.props != nil && d.typ == "struct" {
				addSubs(name, d.props)
			}
		}
	}
	for _, k := range pplHashOrder(pplSortedKeys(props)) {
		fm, _ := props[k].(map[string]any)
		d := pplFieldDefOf(fm)
		if d.esT == "alias" {
			defs[k] = d
			if aliasInPlace {
				t := pplFieldDefOf(pplMappingAt(props, d.alias))
				cols = append(cols, pplCol{name: k, typ: t.typ, esT: t.esT})
			} else {
				aliases = append(aliases, pplCol{name: k, esT: "alias"})
			}
			continue
		}
		defs[k] = d
		cols = append(cols, pplCol{name: k, typ: d.typ, esT: d.esT})
		if d.props != nil && d.typ == "struct" {
			addSubs(k, d.props)
		}
	}
	for _, m := range []pplCol{{name: "_id", typ: "string"}, {name: "_index", typ: "string"}, {name: "_score", typ: "float"},
		{name: "_maxscore", typ: "float"}, {name: "_sort", typ: "bigint"}, {name: "_routing", typ: "string"}} {
		m.meta = true
		cols = append(cols, m)
	}
	for _, a := range aliases {
		t := defs[defs[a.name].alias]
		a.typ, a.esT = t.typ, t.esT
		cols = append(cols, a)
	}
	return cols, defs
}

// pplMappingAt is the mapping of a dotted path.
func pplMappingAt(props map[string]any, p string) map[string]any {
	head, rest, more := strings.Cut(p, ".")
	fm, _ := props[head].(map[string]any)
	if !more || fm == nil {
		return fm
	}
	sub, _ := fm["properties"].(map[string]any)
	return pplMappingAt(sub, rest)
}

// ---------------- source values ----------------

// pplStruct is an object value, keys in the plugin's (HashMap) order.
type pplStruct struct {
	keys []string
	vals []any
	typs []string
	geo  bool // a geo_point
}

// javaString is Java's Map.toString (a geo point's Lombok toString).
func (s *pplStruct) javaString() string {
	if s.geo {
		return fmt.Sprintf("OpenSearchExprGeoPointValue.GeoPoint(lat=%s, lon=%s)", pplText(s.vals[0], "double"), pplText(s.vals[1], "double"))
	}
	var b strings.Builder
	b.WriteByte('{')
	for i, k := range s.keys {
		if i > 0 {
			b.WriteString(", ")
		}
		b.WriteString(k)
		b.WriteByte('=')
		b.WriteString(pplText(s.vals[i], s.typs[i]))
	}
	b.WriteByte('}')
	return b.String()
}

// pplNumText is a number kept as its JSON text (an unmapped value).
type pplNumText string

// pplValue converts a _source value to the column type.
func pplValue(v any, d pplFieldDef) any {
	if v == nil {
		return nil
	}
	if arr, ok := v.([]any); ok && d.typ != "geo_point" && d.typ != "array" {
		var out []any
		for _, e := range arr {
			out = append(out, pplValue(e, d))
		}
		if len(out) == 1 {
			return out[0]
		}
		return out
	}
	switch d.typ {
	case "string", "ip":
		switch x := v.(type) {
		case string:
			return x
		case json.Number:
			return x.String()
		case bool:
			return strconv.FormatBool(x)
		}
		b, _ := json.Marshal(v)
		return string(b)
	case "tinyint", "smallint", "int", "bigint":
		if n, ok := v.(json.Number); ok {
			if i, err := n.Int64(); err == nil {
				return i
			}
			f, _ := n.Float64()
			return int64(f)
		}
		n, ok := pplI(v)
		if !ok {
			return nil
		}
		return n
	case "float", "double":
		if n, ok := v.(json.Number); ok {
			f, _ := n.Float64()
			return f
		}
		f, ok := pplF(v)
		if !ok {
			return nil
		}
		return f
	case "boolean":
		switch x := v.(type) {
		case bool:
			return x
		case string:
			return x == "true"
		}
		return nil
	case "timestamp", "date", "time":
		ms, ok := toEpochMillis(v, "")
		if !ok {
			if s, isS := v.(string); isS {
				if t, ok := pplParseTime(s); ok {
					return t
				}
			}
			return nil
		}
		t := time.UnixMilli(ms).UTC()
		if s, isS := v.(string); isS {
			if pt, ok := parseESDate(s); ok {
				t = pt.UTC()
			}
		}
		return t
	case "geo_point":
		return pplGeoPoint(v)
	case "struct":
		m, ok := v.(*pplJObj)
		if !ok {
			return nil
		}
		return pplStructOf(m, d.props)
	case "array":
		var out []any
		items, ok := v.([]any)
		if !ok {
			items = []any{v}
		}
		for _, it := range items {
			if m, ok := it.(*pplJObj); ok {
				out = append(out, pplStructOf(m, d.props))
			}
		}
		return out
	}
	return pplRawValue(v)
}

func pplRawValue(v any) any {
	switch x := v.(type) {
	case json.Number:
		return pplNumText(x.String())
	case *pplJObj:
		return pplStructOf(x, nil)
	case []any:
		out := make([]any, len(x))
		for i, e := range x {
			out[i] = pplRawValue(e)
		}
		return out
	}
	return v
}

// pplStructOf: the plugin fills a HashMap in _source order.
func pplStructOf(m *pplJObj, props map[string]any) *pplStruct {
	s := &pplStruct{}
	for _, k := range pplHashOrder(m.keys) {
		var v any
		typ := ""
		if fm, ok := props[k].(map[string]any); ok {
			d := pplFieldDefOf(fm)
			v, typ = pplValue(m.m[k], d), d.typ
		} else {
			v = pplRawValue(m.m[k])
		}
		s.keys = append(s.keys, k)
		s.vals = append(s.vals, v)
		s.typs = append(s.typs, typ)
	}
	return s
}

func pplGeoPoint(v any) any {
	var lat, lon any
	switch x := v.(type) {
	case *pplJObj:
		lat, lon = x.m["lat"], x.m["lon"]
	case []any:
		if len(x) == 2 {
			lon, lat = x[0], x[1]
		}
	case string:
		a, b, ok := strings.Cut(x, ",")
		if !ok {
			return nil
		}
		lat, lon = json.Number(strings.TrimSpace(a)), json.Number(strings.TrimSpace(b))
	}
	la, ok1 := pplF(pplRawNumber(lat))
	lo, ok2 := pplF(pplRawNumber(lon))
	if !ok1 || !ok2 {
		return nil
	}
	return &pplStruct{keys: []string{"lat", "lon"}, vals: []any{la, lo}, typs: []string{"double", "double"}, geo: true}
}

func pplRawNumber(v any) any {
	if n, ok := v.(json.Number); ok {
		f, _ := n.Float64()
		return f
	}
	return v
}

// pplPath reads a dotted path from a source document: nested objects or
// dotted keys.
func pplPath(src *pplJObj, p string) (any, bool) {
	if v, ok := src.m[p]; ok {
		return v, true
	}
	for i := 0; i < len(p); i++ {
		if p[i] != '.' {
			continue
		}
		if m, ok := src.m[p[:i]].(*pplJObj); ok {
			if v, ok := pplPath(m, p[i+1:]); ok {
				return v, true
			}
		}
	}
	return nil, false
}

// ---------------- the source scan ----------------

const pplSizeLimit = 10000 // plugins.query.size_limit

func (a *esAPI) pplSource(ctx context.Context, c *pplSourceCmd, src string) (*pplTable, error) {
	st, err := a.state(ctx)
	if err != nil {
		return nil, err
	}
	var names []string
	seen := map[string]bool{}
	for _, ix := range c.indices {
		ns, err := st.resolve(ix.name, resolveOpts{open: true, allowNoIndices: true})
		if err != nil || len(ns) == 0 {
			return nil, pplIndexNotFound(ix.name, c.indices[0].name)
		}
		for _, n := range ns {
			if !seen[n] {
				seen[n] = true
				names = append(names, n)
			}
		}
	}
	sort.Strings(names)
	var maps []map[string]any
	for _, n := range names {
		maps = append(maps, st.defs[n].Mappings)
	}
	cols, defs := pplIndexSchema(maps)
	t := &pplTable{pplSchema: pplSchema{cols: cols, src: src}, implicit: true}
	if len(names) == 0 {
		return t, nil
	}
	var hits []pplHit
	if c.search != "" {
		// a search: the hits in _search's order (by score)
		hits, err = a.pplSearch(ctx, names, c.search)
	} else {
		hits, err = a.pplScan(ctx, st, names, map[string]any{"match_all": map[string]any{}})
		// index order, then document order
		sort.SliceStable(hits, func(i, j int) bool {
			if hits[i].index != hits[j].index {
				return hits[i].index < hits[j].index
			}
			return hits[i].doc.Seq < hits[j].doc.Seq
		})
	}
	if err != nil {
		return nil, err
	}
	for _, h := range hits {
		dv, err := pplDecodeOrdered(h.doc.Source)
		doc, ok := dv.(*pplJObj)
		if err != nil || !ok {
			continue
		}
		row := make([]any, len(cols))
		for i, col := range cols {
			switch {
			case col.meta:
				switch col.name {
				case "_id":
					row[i] = h.doc.ID
				case "_index":
					row[i] = h.index
				case "_score":
					row[i] = 1.0
					if c.search != "" {
						row[i] = float64(float32(h.score))
					}
				}
				continue
			}
			p := col.name
			d := defs[p]
			if d.esT == "alias" {
				p = d.alias
				d = defs[p]
			}
			if v, ok := pplPath(doc, p); ok {
				row[i] = pplValue(v, d)
			}
		}
		t.rows = append(t.rows, row)
	}
	return t, nil
}

type pplHit struct {
	index string
	doc   DocRec
	score float64
}

// pplScan is scanAll keeping the scores.
func (a *esAPI) pplScan(ctx context.Context, st *esState, names []string, query map[string]any) ([]pplHit, error) {
	r, err := parseSearchReq(nil, map[string]any{"query": query})
	if err != nil {
		return nil, err
	}
	var ts []shardTarget
	for _, n := range names {
		for s := 0; s < st.indices[n].Shards; s++ {
			ts = append(ts, shardTarget{index: n, shard: s})
		}
	}
	results, err := a.fanOut(ctx, st, ts, r, -1)
	if err != nil {
		return nil, err
	}
	var out []pplHit
	for _, sr := range results {
		for _, h := range sr.resp.Hits {
			out = append(out, pplHit{index: sr.t.index, doc: h.Doc, score: h.Score})
		}
	}
	return out, nil
}

// pplSearch runs the search command's query_string through _search, for
// its scores and order.
func (a *esAPI) pplSearch(ctx context.Context, names []string, qs string) ([]pplHit, error) {
	r, err := parseSearchBody(nil, map[string]any{"size": pplSizeLimit,
		"query": map[string]any{"query_string": map[string]any{"query": qs}}}, true)
	if err != nil {
		return nil, err
	}
	res, err := a.runSearch(ctx, strings.Join(names, ","), resolveOpts{open: true, allowNoIndices: true}, r)
	if err != nil {
		return nil, err
	}
	hs, _ := get2(res, "hits", "hits").([]any)
	var out []pplHit
	for _, h := range hs {
		m, _ := h.(map[string]any)
		if m == nil {
			continue
		}
		var src []byte
		switch x := m["_source"].(type) {
		case json.RawMessage:
			src = x
		case []byte:
			src = x
		default:
			src, _ = json.Marshal(x)
		}
		ix, _ := m["_index"].(string)
		id, _ := m["_id"].(string)
		sc, _ := m["_score"].(float64)
		out = append(out, pplHit{index: ix, doc: DocRec{ID: id, Source: src}, score: sc})
	}
	return out, nil
}

func get2(m map[string]any, k1, k2 string) any {
	if x, ok := m[k1].(map[string]any); ok {
		return x[k2]
	}
	return nil
}

// pplJObj is a JSON object that keeps its key order.
type pplJObj struct {
	keys []string
	m    map[string]any
}

func (o *pplJObj) MarshalJSON() ([]byte, error) {
	var b bytes.Buffer
	b.WriteByte('{')
	for i, k := range o.keys {
		if i > 0 {
			b.WriteByte(',')
		}
		kb, _ := json.Marshal(k)
		b.Write(kb)
		b.WriteByte(':')
		vb, err := json.Marshal(o.m[k])
		if err != nil {
			return nil, err
		}
		b.Write(vb)
	}
	b.WriteByte('}')
	return b.Bytes(), nil
}

// pplDecodeOrdered decodes JSON with numbers as json.Number and objects
// as *pplJObj.
func pplDecodeOrdered(b []byte) (any, error) {
	d := json.NewDecoder(bytes.NewReader(b))
	d.UseNumber()
	var val func() (any, error)
	val = func() (any, error) {
		t, err := d.Token()
		if err != nil {
			return nil, err
		}
		switch x := t.(type) {
		case json.Delim:
			switch x {
			case '{':
				o := &pplJObj{m: map[string]any{}}
				for d.More() {
					kt, err := d.Token()
					if err != nil {
						return nil, err
					}
					k, _ := kt.(string)
					v, err := val()
					if err != nil {
						return nil, err
					}
					if _, dup := o.m[k]; !dup {
						o.keys = append(o.keys, k)
					}
					o.m[k] = v
				}
				_, err := d.Token()
				return o, err
			case '[':
				a := []any{}
				for d.More() {
					v, err := val()
					if err != nil {
						return nil, err
					}
					a = append(a, v)
				}
				_, err := d.Token()
				return a, err
			}
		}
		return t, nil
	}
	return val()
}

func pplIndexNotFound(name, first string) error {
	reason := fmt.Sprintf("no such index [%s]", name)
	return &pplError{status: 404, typ: "IndexNotFoundException", reason: reason, details: reason, code: "INDEX_NOT_FOUND",
		context:  obsObj{{"stage", "analyzing"}, {"index_name", first}, {"stage_description", "Parsing and validating the query"}},
		location: []string{"while preparing and validating the query plan", "while fetching index mappings"}}
}

// ---------------- commands ----------------

func (t *pplTable) compiler() *pplCompiler { return &pplCompiler{sch: &t.pplSchema, src: t.src} }

func (t *pplTable) apply(cmd pplCmd) error {
	switch c := cmd.(type) {
	case *pplWhereCmd:
		e, err := t.compiler().compile(c.cond)
		if err != nil {
			return err
		}
		var out [][]any
		for _, r := range t.rows {
			if pplTruthy(e.eval(r)) {
				out = append(out, r)
			}
		}
		t.rows = out
	case *pplFieldsCmd:
		return t.fields(c)
	case *pplEvalCmd:
		for _, as := range c.assigns {
			e, err := t.compiler().compile(as.e)
			if err != nil {
				return err
			}
			i := t.find(as.name.name)
			if i < 0 {
				t.cols = append(t.cols, pplCol{name: as.name.name, typ: e.typ})
				for k, r := range t.rows {
					t.rows[k] = append(r, e.eval(r))
				}
				continue
			}
			// a new value of an existing field: the plugin projects it last
			for k, r := range t.rows {
				v := e.eval(r)
				nr := append(append(r[:i:i], r[i+1:]...), v)
				t.rows[k] = nr
			}
			t.cols = append(append(t.cols[:i:i], t.cols[i+1:]...), pplCol{name: as.name.name, typ: e.typ})
		}
	case *pplRenameCmd:
		for k := range c.from {
			from, to := c.from[k].name, c.to[k].name
			if strings.Contains(from, "*") {
				re := regexp.MustCompile("^" + strings.ReplaceAll(regexp.QuoteMeta(from), `\*`, "(.*)") + "$")
				for i, col := range t.cols {
					if col.meta {
						continue
					}
					if m := re.FindStringSubmatch(col.name); m != nil {
						n := to
						for _, g := range m[1:] {
							n = strings.Replace(n, "*", g, 1)
						}
						t.cols[i].name = n
					}
				}
				continue
			}
			i := t.find(from)
			if i < 0 {
				continue // OpenSearch ignores it
			}
			if j := t.find(to); j >= 0 && j != i {
				t.drop(j)
				if j < i {
					i--
				}
			}
			t.cols[i].name = to
			t.cols[i].sub = false
		}
	case *pplSortCmd:
		var keys []*pplCExpr
		for _, k := range c.keys {
			e, err := t.compiler().compile(k.e)
			if err != nil {
				return err
			}
			keys = append(keys, e)
		}
		sort.SliceStable(t.rows, func(i, j int) bool {
			for n, k := range keys {
				a, b := k.eval(t.rows[i]), k.eval(t.rows[j])
				cmp := pplSortCmp(a, b)
				if c.keys[n].desc && a != nil && b != nil {
					cmp = -cmp // descending, nulls still last
				} else if c.keys[n].desc {
					cmp = -cmp
				}
				if cmp != 0 {
					return cmp < 0
				}
			}
			return false
		})
		if c.count > 0 && len(t.rows) > c.count {
			t.rows = t.rows[:c.count]
		}
		t.sorted = true
	case *pplHeadCmd:
		if c.n < 0 {
			break
		}
		from := min(c.from, len(t.rows))
		end := min(from+c.n, len(t.rows))
		t.rows = t.rows[from:end]
	case *pplDedupCmd:
		return t.dedup(c)
	case *pplStatsCmd:
		return t.stats(c)
	case *pplEventstatsCmd:
		return t.eventstats(c)
	case *pplTimechartCmd:
		return t.timechart(c)
	case *pplTopCmd:
		return t.top(c)
	case *pplParseCmd:
		return t.parse(c)
	case *pplFillnullCmd:
		return t.fillnull(c)
	default:
		if ok, err := t.applyMore(cmd); ok {
			return err
		}
		return fmt.Errorf("ppl: unsupported command %T", cmd)
	}
	return nil
}

func (t *pplTable) drop(i int) {
	t.cols = append(t.cols[:i:i], t.cols[i+1:]...)
	for k, r := range t.rows {
		t.rows[k] = append(r[:i:i], r[i+1:]...)
	}
}

func (t *pplTable) project(idx []int) {
	cols := make([]pplCol, len(idx))
	for k, i := range idx {
		cols[k] = t.cols[i]
	}
	for n, r := range t.rows {
		nr := make([]any, len(idx))
		for k, i := range idx {
			nr[k] = r[i]
		}
		t.rows[n] = nr
	}
	t.cols = cols
}

// match expands a field name, possibly with * wildcards, to column
// indices.
func (t *pplTable) match(n pplName) ([]int, error) {
	if !strings.Contains(n.name, "*") {
		i, err := t.lookup(n.name, n.pos)
		if err != nil {
			return nil, err
		}
		return []int{i}, nil
	}
	var out []int
	for i, c := range t.cols {
		if c.meta || c.sub {
			continue
		}
		if ok, _ := path.Match(n.name, c.name); ok {
			out = append(out, i)
		}
	}
	return out, nil
}

func (t *pplTable) fields(c *pplFieldsCmd) error {
	var sel []int
	in := map[int]bool{}
	for _, n := range c.names {
		idx, err := t.match(n)
		if err != nil {
			return err
		}
		for _, i := range idx {
			if !in[i] {
				in[i] = true
				sel = append(sel, i)
			}
		}
	}
	if c.minus {
		var keep []int
		for i := range t.cols {
			if !in[i] {
				keep = append(keep, i)
			}
		}
		t.project(keep)
		return nil
	}
	t.project(sel)
	t.implicit = false
	return nil
}

func (t *pplTable) dedup(c *pplDedupCmd) error {
	var idx []int
	for _, n := range c.fields {
		i, err := t.lookup(n.name, n.pos)
		if err != nil {
			return err
		}
		idx = append(idx, i)
	}
	key := func(r []any) (string, bool) {
		var parts []any
		for _, i := range idx {
			if r[i] == nil {
				return "", false
			}
			parts = append(parts, r[i])
		}
		b, _ := json.Marshal(pplJSONable(parts))
		return string(b), true
	}
	var out [][]any
	if c.consecutive {
		prev := ""
		for _, r := range t.rows {
			k, ok := key(r)
			if !ok {
				if c.keepEmpty {
					out = append(out, r)
				}
				continue
			}
			if k != prev || len(out) == 0 {
				out = append(out, r)
			}
			prev = k
		}
		t.rows = out
		return nil
	}
	seen := map[string]int{}
	for _, r := range t.rows {
		k, ok := key(r)
		if !ok {
			if c.keepEmpty {
				out = append(out, r)
			}
			continue
		}
		if seen[k] < c.n {
			seen[k]++
			out = append(out, r)
		}
	}
	// the plugin numbers rows per key and returns them in key order,
	// unless a sort ordered them
	sort.SliceStable(out, func(a, b int) bool {
		if t.sorted {
			return false
		}
		for _, i := range idx {
			if c := pplSortCmp(out[a][i], out[b][i]); c != 0 {
				return c < 0
			}
		}
		return false
	})
	t.rows = out
	return nil
}

// pplJSONable makes values encodable for keys.
func pplJSONable(v any) any {
	switch x := v.(type) {
	case []any:
		out := make([]any, len(x))
		for i, e := range x {
			out[i] = pplJSONable(e)
		}
		return out
	case *pplStruct:
		return x.javaString()
	case time.Time:
		return x.UnixNano()
	}
	return v
}

func (t *pplTable) parse(c *pplParseCmd) error {
	src, err := t.compiler().compile(c.field)
	if err != nil {
		return err
	}
	re, rerr := regexp.Compile("^(?:" + c.pattern + ")$")
	if rerr != nil {
		return pplSemantic("IllegalArgumentException", fmt.Sprintf("Invalid regex pattern: %v", rerr))
	}
	var targets []int
	for _, name := range re.SubexpNames()[1:] {
		if name == "" {
			continue
		}
		i := t.find(name)
		if i < 0 {
			t.cols = append(t.cols, pplCol{name: name, typ: "string"})
			for k, r := range t.rows {
				t.rows[k] = append(r, nil)
			}
			i = len(t.cols) - 1
		} else {
			t.cols[i] = pplCol{name: name, typ: "string"}
		}
		targets = append(targets, i)
	}
	names := re.SubexpNames()
	for _, r := range t.rows {
		v := src.eval(r)
		var m []string
		if v != nil {
			m = re.FindStringSubmatch(pplText(v, src.typ))
		}
		k := 0
		for g := 1; g < len(names); g++ {
			if names[g] == "" {
				continue
			}
			if m != nil {
				r[targets[k]] = m[g]
			} else {
				r[targets[k]] = ""
			}
			k++
		}
	}
	return nil
}

func pplFillCompatible(vt, ft string) bool {
	switch {
	case vt == ft:
		return true
	case pplIsNum(vt) && pplIsNum(ft):
		return true
	}
	return false
}

func (t *pplTable) fillnull(c *pplFillnullCmd) error {
	type fill struct {
		i int
		e *pplCExpr
	}
	var fills []fill
	add := func(i int, e *pplCExpr) error {
		if !pplFillCompatible(e.typ, t.cols[i].typ) {
			return pplSemanticCheck(fmt.Sprintf("fillnull failed: replacement value type %s is not compatible with field '%s' (type: %s). The replacement value type must match the field type.",
				pplCalciteType(e.typ), t.cols[i].name, pplCalciteType(t.cols[i].typ)))
		}
		fills = append(fills, fill{i, e})
		return nil
	}
	if c.using != nil {
		for _, u := range c.using {
			i, err := t.lookup(u.name.name, u.name.pos)
			if err != nil {
				return err
			}
			e, err := t.compiler().compile(u.e)
			if err != nil {
				return err
			}
			if err := add(i, e); err != nil {
				return err
			}
		}
	} else {
		e, err := t.compiler().compile(c.value)
		if err != nil {
			return err
		}
		if c.fields == nil {
			for i, col := range t.cols {
				if col.meta || (t.implicit && col.sub && t.find(pplParentName(col.name)) >= 0) {
					continue
				}
				if err := add(i, e); err != nil {
					return err
				}
			}
		} else {
			for _, n := range c.fields {
				i, err := t.lookup(n.name, n.pos)
				if err != nil {
					return err
				}
				if err := add(i, e); err != nil {
					return err
				}
			}
		}
	}
	for _, r := range t.rows {
		for _, f := range fills {
			if r[f.i] == nil {
				r[f.i] = pplConvert(f.e.eval(r), f.e.typ, t.cols[f.i].typ)
			}
		}
	}
	return nil
}

func pplParentName(n string) string {
	i := strings.LastIndexByte(n, '.')
	if i < 0 {
		return ""
	}
	return n[:i]
}

// ---------------- stats ----------------

type pplAgg struct {
	spec pplAggSpec
	arg  *pplCExpr // nil for count()
	typ  string
	pct  float64
	n    int // take's count
}

func (t *pplTable) compileAgg(a pplAggSpec) (*pplAgg, error) {
	g := &pplAgg{spec: a}
	fn := a.fn
	if n := pplPercentileShorthand(fn); n >= 0 && !pplAggFuncs[fn] {
		g.pct, fn = float64(n), "percentile"
		g.spec.fn = fn
	}
	if fn == "median" {
		g.pct, fn = 50, "percentile"
		g.spec.fn = fn
	}
	if len(a.args) > 0 {
		e, err := t.compiler().compile(a.args[0])
		if err != nil {
			return nil, err
		}
		g.arg = e
	}
	argT := ""
	if g.arg != nil {
		argT = g.arg.typ
	}
	switch fn {
	case "count", "distinct_count", "dc", "distinct_count_approx":
		g.typ = "bigint"
	case "sum":
		if pplIsInt(argT) {
			g.typ = "bigint"
		} else {
			g.typ = "double"
		}
	case "avg":
		if argT == "float" {
			g.typ = "float"
		} else {
			g.typ = "double"
		}
	case "min", "max":
		g.typ = argT
	case "stddev_pop", "stddev_samp", "var_pop", "var_samp":
		g.typ = "double"
	case "percentile", "percentile_approx":
		if len(a.args) >= 2 {
			l, ok := a.args[1].(*pplLit)
			if !ok {
				return nil, pplSemantic("ExpressionEvaluationException", "percentile expects a literal percentage")
			}
			g.pct, _ = pplF(l.v)
		}
		if !pplIsNum(argT) {
			return nil, pplSemantic("ExpressionEvaluationException", "Aggregation function PERCENTILE_APPROX expects field type and additional arguments {[INTEGER,INTEGER]|[INTEGER,DOUBLE]|[DOUBLE,INTEGER]|[DOUBLE,DOUBLE]|[INTEGER,INTEGER,INTEGER]|[INTEGER,INTEGER,DOUBLE]|[INTEGER,DOUBLE,INTEGER]|[INTEGER,DOUBLE,DOUBLE]|[DOUBLE,INTEGER,INTEGER]|[DOUBLE,INTEGER,DOUBLE]|[DOUBLE,DOUBLE,INTEGER]|[DOUBLE,DOUBLE,DOUBLE]}, but got ["+pplSQLType(argT)+",INTEGER]")
		}
		g.typ = argT
	case "take":
		g.n = 10
		if len(a.args) >= 2 {
			if l, ok := a.args[1].(*pplLit); ok {
				n, _ := pplI(l.v)
				g.n = int(n)
			}
		}
		g.typ = "array"
	case "values", "list":
		g.typ = "array"
	case "earliest", "latest":
		if len(a.args) < 2 && t.find("@timestamp") < 0 {
			return nil, pplSemantic("IllegalArgumentException", "Default @timestamp field not found. Please specify a time field explicitly.")
		}
		g.typ = argT
	default:
		return nil, pplSemantic("ExpressionEvaluationException", "unsupported aggregation "+fn)
	}
	return g, nil
}

func (g *pplAgg) compute(rows [][]any, tsCol int) any {
	if g.arg == nil { // count()
		return int64(len(rows))
	}
	var vals []any
	for _, r := range rows {
		if v := g.arg.eval(r); v != nil {
			vals = append(vals, v)
		}
	}
	nums := func() []float64 {
		var xs []float64
		for _, v := range vals {
			if f, ok := pplF(v); ok {
				xs = append(xs, f)
			}
		}
		return xs
	}
	switch g.spec.fn {
	case "count":
		return int64(len(vals))
	case "distinct_count", "dc", "distinct_count_approx":
		set := map[string]bool{}
		for _, v := range vals {
			b, _ := json.Marshal(pplJSONable(v))
			set[string(b)] = true
		}
		return int64(len(set))
	case "sum":
		if g.typ == "bigint" {
			var s int64
			for _, v := range vals {
				n, _ := pplI(v)
				s += n
			}
			return s
		}
		s := 0.0
		for _, x := range nums() {
			s += x
		}
		return s
	case "avg":
		xs := nums()
		if len(xs) == 0 {
			return nil
		}
		s := 0.0
		for _, x := range xs {
			s += x
		}
		return pplNumOf(s/float64(len(xs)), g.typ)
	case "min", "max":
		var best any
		for _, v := range vals {
			if best == nil {
				best = v
				continue
			}
			c := pplSortCmp(v, best)
			if g.spec.fn == "min" && c < 0 || g.spec.fn == "max" && c > 0 {
				best = v
			}
		}
		return best
	case "stddev_pop", "stddev_samp", "var_pop", "var_samp":
		xs := nums()
		n := float64(len(xs))
		samp := strings.HasSuffix(g.spec.fn, "samp")
		if n == 0 || samp && n < 2 {
			return nil
		}
		mean := 0.0
		for _, x := range xs {
			mean += x
		}
		mean /= n
		ss := 0.0
		for _, x := range xs {
			ss += (x - mean) * (x - mean)
		}
		d := n
		if samp {
			d = n - 1
		}
		v := ss / d
		if strings.HasPrefix(g.spec.fn, "stddev") {
			return math.Sqrt(v)
		}
		return v
	case "percentile", "percentile_approx":
		xs := nums()
		if len(xs) == 0 {
			return nil
		}
		q := tdigestOf(xs, 100, false).quantile(g.pct / 100)
		return pplNumOf(q, g.typ)
	case "take":
		out := []any{}
		for _, v := range vals {
			if len(out) >= g.n {
				break
			}
			out = append(out, v)
		}
		return out
	case "list":
		out := []any{}
		return append(out, vals...)
	case "values":
		set := map[string]any{}
		for _, v := range vals {
			set[pplText(v, g.arg.typ)] = v
		}
		ks := make([]string, 0, len(set))
		for k := range set {
			ks = append(ks, k)
		}
		sort.Strings(ks)
		out := []any{}
		for _, k := range ks {
			out = append(out, set[k])
		}
		return out
	case "earliest", "latest":
		var best any
		var bt time.Time
		for _, r := range rows {
			v := g.arg.eval(r)
			ts, ok := r[tsCol].(time.Time)
			if v == nil || !ok {
				continue
			}
			if best == nil || g.spec.fn == "earliest" && ts.Before(bt) || g.spec.fn == "latest" && ts.After(bt) {
				best, bt = v, ts
			}
		}
		return best
	}
	return nil
}

// pplSpanKey buckets a value: a time rounded down to the interval
// (calendar units from the epoch's calendar), or a number.
func pplSpanKey(v any, sp *pplSpan) any {
	if t, ok := v.(time.Time); ok {
		n := int64(sp.value)
		if n <= 0 {
			n = 1
		}
		switch sp.unit {
		case "M", "q", "y":
			months := map[string]int64{"M": 1, "q": 3, "y": 12}[sp.unit] * n
			m := int64(t.Year()-1970)*12 + int64(t.Month()-1)
			m = pplFloorDiv(m, months) * months
			return time.Date(1970+int(pplFloorDiv(m, 12)), time.Month(m-pplFloorDiv(m, 12)*12+1), 1, 0, 0, 0, 0, time.UTC)
		case "w":
			// weeks start on Monday; the epoch was a Thursday
			days := pplFloorDiv(t.Unix(), 86400) + 3
			days = pplFloorDiv(days, 7*n)*7*n - 3
			return time.Unix(days*86400, 0).UTC()
		}
		unit := map[string]int64{"ms": 1, "s": 1000, "m": 60000, "h": 3600000, "d": 86400000, "": 1}[sp.unit]
		w := unit * n
		ms := t.UnixMilli()
		return time.UnixMilli(pplFloorDiv(ms, w) * w).UTC()
	}
	if n, ok := v.(int64); ok && sp.value == math.Trunc(sp.value) {
		w := int64(sp.value)
		return pplFloorDiv(n, w) * w
	}
	f, ok := pplF(v)
	if !ok {
		return nil
	}
	return math.Floor(f/sp.value) * sp.value
}

func pplFloorDiv(a, b int64) int64 {
	q := a / b
	if (a%b != 0) && ((a < 0) != (b < 0)) {
		q--
	}
	return q
}

// pplKey is a compiled group-by key of stats or eventstats.
type pplKey struct {
	e    *pplCExpr
	span *pplSpan
	name string
	typ  string
}

func (t *pplTable) groupKeys(by []pplGroupSpec) ([]pplKey, error) {
	var keys []pplKey
	for _, g := range by {
		k := pplKey{name: g.text, span: g.span}
		if g.alias != "" {
			k.name = g.alias
		}
		if g.span != nil {
			i, err := t.lookup(g.span.field.name, g.span.field.pos)
			if err != nil {
				return nil, err
			}
			k.e = &pplCExpr{typ: t.cols[i].typ, eval: func(r []any) any { return r[i] }}
			k.typ = t.cols[i].typ
			if pplIsInt(k.typ) && g.span.value != math.Trunc(g.span.value) {
				k.typ = "double"
			}
			if k.typ == "date" && strings.Contains("ms s m h", g.span.unit) {
				k.typ = "timestamp"
			}
		} else {
			e, err := t.compiler().compile(g.e)
			if err != nil {
				return nil, err
			}
			k.e, k.typ = e, e.typ
		}
		keys = append(keys, k)
	}
	return keys, nil
}

// keyOf is row r's group key; skip: r has no time bucket (a date
// histogram has no missing bucket).
func keyOf(keys []pplKey, r []any) (kv []any, skip bool) {
	kv = make([]any, len(keys))
	for i, k := range keys {
		v := k.e.eval(r)
		if k.span != nil && v != nil {
			v = pplSpanKey(v, k.span)
		}
		if k.span != nil && v == nil && pplIsTime(k.e.typ) {
			skip = true
		}
		if k.span != nil && k.typ == "double" {
			if n, ok := v.(int64); ok {
				v = float64(n)
			}
		}
		kv[i] = v
	}
	return kv, skip
}

func (t *pplTable) stats(c *pplStatsCmd) error {
	var aggs []*pplAgg
	for _, a := range c.aggs {
		g, err := t.compileAgg(a)
		if err != nil {
			return err
		}
		aggs = append(aggs, g)
	}
	keys, err := t.groupKeys(c.by)
	if err != nil {
		return err
	}
	tsCol := t.find("@timestamp")
	type group struct {
		kv   []any
		rows [][]any
	}
	groups := map[string]*group{}
	var order []*group
	for _, r := range t.rows {
		kv, skip := keyOf(keys, r)
		if skip {
			continue
		}
		b, _ := json.Marshal(pplJSONable(kv))
		g := groups[string(b)]
		if g == nil {
			g = &group{kv: kv}
			groups[string(b)] = g
			order = append(order, g)
		}
		g.rows = append(g.rows, r)
	}
	if len(keys) == 0 && len(order) == 0 {
		order = append(order, &group{})
	}
	// the composite aggregation's order: plain keys first, then spans
	var prio []int
	for i, k := range keys {
		if k.span == nil {
			prio = append(prio, i)
		}
	}
	for i, k := range keys {
		if k.span != nil {
			prio = append(prio, i)
		}
	}
	sort.SliceStable(order, func(a, b int) bool {
		for _, i := range prio {
			if c := pplSortCmp(order[a].kv[i], order[b].kv[i]); c != 0 {
				return c < 0
			}
		}
		return false
	})
	var cols []pplCol
	for _, g := range aggs {
		name := g.spec.text
		if g.spec.alias != "" {
			name = g.spec.alias
		}
		cols = append(cols, pplCol{name: name, typ: g.typ})
	}
	for _, k := range keys {
		cols = append(cols, pplCol{name: k.name, typ: k.typ})
	}
	var rows [][]any
	for _, g := range order {
		row := make([]any, 0, len(cols))
		for _, a := range aggs {
			row = append(row, a.compute(g.rows, tsCol))
		}
		row = append(row, g.kv...)
		rows = append(rows, row)
	}
	t.cols, t.rows, t.implicit, t.sorted = cols, rows, false, false
	return nil
}

func (t *pplTable) top(c *pplTopCmd) error {
	var fidx, gidx []int
	for _, n := range c.fields {
		i, err := t.lookup(n.name, n.pos)
		if err != nil {
			return err
		}
		fidx = append(fidx, i)
	}
	for _, n := range c.by {
		i, err := t.lookup(n.name, n.pos)
		if err != nil {
			return err
		}
		gidx = append(gidx, i)
	}
	type cnt struct {
		gv, fv []any
		n      int64
	}
	type grp struct {
		gv     []any
		counts map[string]*cnt
		order  []*cnt
	}
	groups := map[string]*grp{}
	var gorder []*grp
	pick := func(r []any, idx []int) []any {
		out := make([]any, len(idx))
		for k, i := range idx {
			out[k] = r[i]
		}
		return out
	}
	for _, r := range t.rows {
		gv, fv := pick(r, gidx), pick(r, fidx)
		gb, _ := json.Marshal(pplJSONable(gv))
		g := groups[string(gb)]
		if g == nil {
			g = &grp{gv: gv, counts: map[string]*cnt{}}
			groups[string(gb)] = g
			gorder = append(gorder, g)
		}
		fb, _ := json.Marshal(pplJSONable(fv))
		ct := g.counts[string(fb)]
		if ct == nil {
			ct = &cnt{gv: gv, fv: fv}
			g.counts[string(fb)] = ct
			g.order = append(g.order, ct)
		}
		ct.n++
	}
	nullsLast := func(a, b any) int {
		switch {
		case a == nil && b == nil:
			return 0
		case a == nil:
			return 1
		case b == nil:
			return -1
		}
		return pplSortCmp(a, b)
	}
	sort.SliceStable(gorder, func(a, b int) bool {
		for k := range gidx {
			if c := pplSortCmp(gorder[a].gv[k], gorder[b].gv[k]); c != 0 {
				return c < 0
			}
		}
		return false
	})
	var cols []pplCol
	for _, i := range gidx {
		cols = append(cols, pplCol{name: t.cols[i].name, typ: t.cols[i].typ})
	}
	for _, i := range fidx {
		cols = append(cols, pplCol{name: t.cols[i].name, typ: t.cols[i].typ})
	}
	if c.showCount {
		cols = append(cols, pplCol{name: c.countField, typ: "bigint"})
	}
	var rows [][]any
	for _, g := range gorder {
		cs := g.order
		sort.SliceStable(cs, func(a, b int) bool {
			if cs[a].n != cs[b].n {
				if c.rare {
					return cs[a].n < cs[b].n
				}
				return cs[a].n > cs[b].n
			}
			for k := range fidx {
				if c := nullsLast(cs[a].fv[k], cs[b].fv[k]); c != 0 {
					return c < 0
				}
			}
			return false
		})
		for i, ct := range cs {
			if i >= c.n {
				break
			}
			row := append(append([]any{}, ct.gv...), ct.fv...)
			if c.showCount {
				row = append(row, ct.n)
			}
			rows = append(rows, row)
		}
	}
	t.cols, t.rows, t.implicit = cols, rows, false
	return nil
}

// visible is the response's columns: an implicit projection drops the
// metadata fields and sub-fields shown inside their object.
func (t *pplTable) visible() []int {
	var out []int
	for i, c := range t.cols {
		if t.implicit {
			if c.meta {
				continue
			}
			if c.sub && t.find(pplParentName(c.name)) >= 0 {
				continue
			}
		}
		out = append(out, i)
	}
	return out
}

// ---------------- eventstats ----------------

// eventstats appends to every row its group's aggregations; rows keep
// their order, and a row with no time bucket gets nulls.
func (t *pplTable) eventstats(c *pplEventstatsCmd) error {
	var aggs []*pplAgg
	for _, a := range c.aggs {
		g, err := t.compileAgg(a)
		if err != nil {
			return err
		}
		aggs = append(aggs, g)
	}
	keys, err := t.groupKeys(c.by)
	if err != nil {
		return err
	}
	tsCol := t.find("@timestamp")
	groupOf := make([]string, len(t.rows))
	members := map[string][][]any{}
	for i, r := range t.rows {
		kv, skip := keyOf(keys, r)
		if skip {
			groupOf[i] = "\x00skip"
			continue
		}
		b, _ := json.Marshal(pplJSONable(kv))
		groupOf[i] = string(b)
		members[string(b)] = append(members[string(b)], r)
	}
	vals := map[string][]any{}
	for k, rows := range members {
		v := make([]any, len(aggs))
		for j, a := range aggs {
			v[j] = a.compute(rows, tsCol)
		}
		vals[k] = v
	}
	for _, a := range aggs {
		name := a.spec.text
		if a.spec.alias != "" {
			name = a.spec.alias
		}
		t.cols = append(t.cols, pplCol{name: name, typ: a.typ})
	}
	for i, r := range t.rows {
		v := vals[groupOf[i]]
		if v == nil {
			v = make([]any, len(aggs))
		}
		nr := make([]any, 0, len(r)+len(v))
		t.rows[i] = append(append(nr, r...), v...)
	}
	// OpenSearch's window runs partition by partition: grouped by a
	// string field, the partitions come in java.util.HashMap order of
	// their values, each partition's rows in their order
	if len(keys) == 1 && keys[0].span == nil && keys[0].typ == "string" {
		var names []string
		part := map[string][][]any{}
		for i, r := range t.rows {
			k := groupOf[i]
			if _, ok := part[k]; !ok {
				names = append(names, k)
			}
			part[k] = append(part[k], r)
		}
		val := map[string]string{} // the value's text -> the group key
		var texts []string
		for _, k := range names {
			var s any
			json.Unmarshal([]byte(k), &s)
			txt := fmt.Sprint(s)
			if l, ok := s.([]any); ok && len(l) == 1 {
				txt = fmt.Sprint(l[0])
			}
			val[txt] = k
			texts = append(texts, txt)
		}
		if len(val) == len(names) {
			rows := t.rows[:0:0]
			for _, txt := range pplHashOrder(texts) {
				rows = append(rows, part[val[txt]]...)
			}
			t.rows = rows
		}
		t.sorted = false
	}
	return nil
}

// ---------------- timechart ----------------

// timechart is stats by span(@timestamp) and the by field, with the by
// field's values beyond the top limit (ranked by the sum of their
// aggregated values) folded into OTHER, or dropped with useother=false.
// Rows come by time, then value; columns are @timestamp, the field, the
// aggregation.
func (t *pplTable) timechart(c *pplTimechartCmd) error {
	st := &pplStatsCmd{aggs: []pplAggSpec{c.agg},
		by: []pplGroupSpec{{span: c.span, alias: "@timestamp", text: "@timestamp", fieldPos: c.span.field.pos}}}
	if c.by == nil {
		if err := t.stats(st); err != nil {
			return err
		}
		t.reorder([]int{1, 0})
		t.sortBy(0)
		return nil
	}
	col, err := t.lookup(c.by.name, c.by.pos)
	if err != nil {
		return err
	}
	st.by = append(st.by, pplGroupSpec{e: &pplField{name: c.by.name, pos: c.by.pos}, text: c.by.name, fieldPos: c.by.pos})
	src := &pplTable{pplSchema: t.pplSchema, rows: t.rows}
	first := &pplTable{pplSchema: t.pplSchema, rows: t.rows}
	if err := first.stats(st); err != nil {
		return err
	}
	// rank the values by the sum of their buckets' aggregations
	total := map[string]float64{}
	var cats []string
	catKey := func(v any) string { b, _ := json.Marshal(pplJSONable(v)); return string(b) }
	vals := map[string]any{}
	for _, r := range first.rows {
		k := catKey(r[2])
		if _, ok := vals[k]; !ok {
			vals[k] = r[2]
			cats = append(cats, k)
		}
		f, _ := pplF(r[0])
		total[k] += f
	}
	out := first
	if c.limit > 0 && len(cats) > c.limit {
		sort.SliceStable(cats, func(i, j int) bool {
			if total[cats[i]] != total[cats[j]] {
				return total[cats[i]] > total[cats[j]]
			}
			return pplSortCmp(vals[cats[i]], vals[cats[j]]) < 0
		})
		top := map[string]bool{}
		for _, k := range cats[:c.limit] {
			top[k] = true
		}
		var rows [][]any
		for _, r := range src.rows {
			if top[catKey(r[col])] {
				rows = append(rows, r)
			} else if c.useOther {
				nr := append([]any(nil), r...)
				nr[col] = "OTHER"
				rows = append(rows, nr)
			}
		}
		out = &pplTable{pplSchema: t.pplSchema, rows: rows}
		if err := out.stats(st); err != nil {
			return err
		}
	}
	t.pplSchema, t.rows, t.implicit, t.sorted = out.pplSchema, out.rows, false, false
	t.reorder([]int{1, 2, 0})
	t.sortBy(0, 1)
	return nil
}

// reorder makes column order[i] the i'th.
func (t *pplTable) reorder(order []int) {
	cols := make([]pplCol, len(order))
	for i, j := range order {
		cols[i] = t.cols[j]
	}
	for ri, r := range t.rows {
		nr := make([]any, len(order))
		for i, j := range order {
			nr[i] = r[j]
		}
		t.rows[ri] = nr
	}
	t.cols = cols
}

// sortBy sorts the rows by the columns given, ascending.
func (t *pplTable) sortBy(cols ...int) {
	sort.SliceStable(t.rows, func(a, b int) bool {
		for _, c := range cols {
			if x := pplSortCmp(t.rows[a][c], t.rows[b][c]); x != 0 {
				return x < 0
			}
		}
		return false
	})
	t.sorted = true
}
