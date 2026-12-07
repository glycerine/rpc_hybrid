package brief

import (
	"bytes"
	"context"
	"crypto/rand"
	"encoding/base64"
	"encoding/binary"
	"encoding/json"
	"fmt"
	"io"
	"math"
	"net/http"
	"net/url"
	"strconv"
	"strings"
	"time"
)

// The OpenSearch observability plugin's object store (OPENSEARCH_DASH_SPEC
// §6): /_plugins/_observability/object, which observabilityDashboards uses
// for notebooks, saved PPL queries and visualizations, operational panels,
// applications and timestamps. Objects live in the plugin's own index,
// .opensearch-observability, with its mapping; this file reaches that
// index through Brief's document API, as the plugin reaches OpenSearch's.
// Shapes, statuses and reasons are pinned against OpenSearch 3.10.1
// (os_obs_test.go).

const osObsIndex = ".opensearch-observability"

// osObsDefaultMax is the plugin's
// opensearch.observability.general.defaultItemsQueryCount.
const osObsDefaultMax = 1000

func init() { esRouteHooks = append(esRouteHooks, registerOSObs) }

func registerOSObs(a *esAPI) {
	const base = "/_plugins/_observability/object"
	const getParams = "objectId objectIdList objectType sortField sortOrder fromIndex maxItems name query lastUpdatedTimeMs createdTimeMs"
	a.route("GET", base, getParams, osObsOnly(a.osObsList))
	a.route("GET", base+"/{objectId}", getParams, osObsOnly(a.osObsGetOne))
	a.route("POST", base, "objectId", osObsOnly(a.osObsCreate))
	a.route("PUT", base+"/{objectId}", "", osObsOnly(a.osObsUpdate))
	a.route("DELETE", base, "objectId objectIdList", osObsOnly(a.osObsDelete))
	a.route("DELETE", base+"/{objectId}", "objectIdList", osObsOnly(a.osObsDelete))
}

// osObsOnly: Elasticsearch has no such plugin, so Kibana's dialect gets
// the router's no-handler 400.
func osObsOnly(h func(q *esReq) error) func(q *esReq) error {
	return func(q *esReq) error {
		if !q.os {
			e := esErr(400, "illegal_argument_exception", "no handler found for uri [%s] and method [%s]", q.r.URL.RequestURI(), q.r.Method)
			e.Plain = true
			return e
		}
		return h(q)
	}
}

// ---------------- ordered JSON ----------------

// obsKV and obsObj are a JSON object that keeps its key order: the plugin
// writes its fields in model order.
type obsKV struct {
	k string
	v any
}

type obsObj []obsKV

func (o obsObj) MarshalJSON() ([]byte, error) {
	var b bytes.Buffer
	b.WriteByte('{')
	for i, kv := range o {
		if i > 0 {
			b.WriteByte(',')
		}
		k, _ := json.Marshal(kv.k)
		b.Write(k)
		b.WriteByte(':')
		enc := json.NewEncoder(&b)
		enc.SetEscapeHTML(false)
		if err := enc.Encode(kv.v); err != nil {
			return nil, err
		}
		b.Truncate(b.Len() - 1) // Encode's newline
	}
	b.WriteByte('}')
	return b.Bytes(), nil
}

// obsV is a parsed JSON value that keeps object key order, as the plugin's
// streaming parser sees it. kind: o object, a array, s string, n number,
// b boolean, z null.
type obsV struct {
	kind byte
	s    string // string, number literal, or "true"/"false"
	keys []string
	vals []*obsV // object values, or array elements
}

func obsDecode(b []byte) (*obsV, error) {
	d := json.NewDecoder(bytes.NewReader(b))
	d.UseNumber()
	v, err := obsDecodeValue(d)
	if err != nil {
		return nil, esErr(400, "json_parse_exception", "%v", err)
	}
	return v, nil
}

func obsDecodeValue(d *json.Decoder) (*obsV, error) {
	t, err := d.Token()
	if err != nil {
		return nil, err
	}
	switch x := t.(type) {
	case json.Delim:
		switch x {
		case '{':
			v := &obsV{kind: 'o'}
			for d.More() {
				kt, err := d.Token()
				if err != nil {
					return nil, err
				}
				k, _ := kt.(string)
				c, err := obsDecodeValue(d)
				if err != nil {
					return nil, err
				}
				v.keys = append(v.keys, k)
				v.vals = append(v.vals, c)
			}
			if _, err := d.Token(); err != nil {
				return nil, err
			}
			return v, nil
		case '[':
			v := &obsV{kind: 'a'}
			for d.More() {
				c, err := obsDecodeValue(d)
				if err != nil {
					return nil, err
				}
				v.vals = append(v.vals, c)
			}
			if _, err := d.Token(); err != nil {
				return nil, err
			}
			return v, nil
		}
		return nil, fmt.Errorf("unexpected %v", x)
	case string:
		return &obsV{kind: 's', s: x}, nil
	case json.Number:
		return &obsV{kind: 'n', s: string(x)}, nil
	case bool:
		return &obsV{kind: 'b', s: strconv.FormatBool(x)}, nil
	case nil:
		return &obsV{kind: 'z'}, nil
	}
	return nil, fmt.Errorf("unexpected token %v", t)
}

// obsFromAny turns a decoded document (json.Number numbers) into an obsV.
func obsFromAny(x any) *obsV {
	switch y := x.(type) {
	case map[string]any:
		v := &obsV{kind: 'o'}
		for _, k := range sortedKeys(y) {
			v.keys = append(v.keys, k)
			v.vals = append(v.vals, obsFromAny(y[k]))
		}
		return v
	case []any:
		v := &obsV{kind: 'a'}
		for _, c := range y {
			v.vals = append(v.vals, obsFromAny(c))
		}
		return v
	case string:
		return &obsV{kind: 's', s: y}
	case json.Number:
		return &obsV{kind: 'n', s: string(y)}
	case float64:
		return &obsV{kind: 'n', s: strconv.FormatFloat(y, 'f', -1, 64)}
	case bool:
		return &obsV{kind: 'b', s: strconv.FormatBool(y)}
	}
	return &obsV{kind: 'z'}
}

// tokenName is Jackson's name for the token that starts v.
func (v *obsV) tokenName() string {
	switch v.kind {
	case 'o':
		return "START_OBJECT"
	case 'a':
		return "START_ARRAY"
	case 's':
		return "VALUE_STRING"
	case 'n':
		if strings.ContainsAny(v.s, ".eE") {
			return "VALUE_NUMBER_FLOAT"
		}
		return "VALUE_NUMBER_INT"
	case 'b':
		if v.s == "true" {
			return "VALUE_TRUE"
		}
		return "VALUE_FALSE"
	}
	return "VALUE_NULL"
}

func obsExpect(want string, v *obsV) *esError {
	return esErr(400, "parsing_exception", "Failed to parse object: expecting token of type [%s] but found [%s]", want, v.tokenName())
}

// ---------------- the plugin's models ----------------

// obsField is one field of a model. kind: s text, i int, L list of text,
// o object, A list of objects, X selected_labels (see below).
type obsField struct {
	name     string
	kind     byte
	sub      []obsField
	required bool
}

func obsS(name string) obsField    { return obsField{name: name, kind: 's'} }
func obsReqS(name string) obsField { return obsField{name: name, kind: 's', required: true} }

var (
	obsToken     = []obsField{obsReqS("name"), obsReqS("type")}
	obsDateRange = []obsField{obsReqS("start"), obsReqS("end"), obsReqS("text")}
	obsFields    = []obsField{obsReqS("text"), {name: "tokens", kind: 'A', sub: obsToken, required: true}}

	obsSavedQuery = []obsField{obsS("name"), obsS("description"), obsS("query"),
		{name: "selected_date_range", kind: 'o', sub: obsDateRange},
		{name: "selected_timestamp", kind: 'o', sub: obsToken},
		{name: "selected_fields", kind: 'o', sub: obsFields}}

	// selected_labels: the 3.10.1 plugin wants an array there and then
	// reads it as an object, so no value parses (pinned).
	obsSavedVisualization = []obsField{obsS("name"), obsS("description"), obsS("query"), obsS("type"),
		{name: "selected_date_range", kind: 'o', sub: obsDateRange},
		{name: "selected_timestamp", kind: 'o', sub: obsToken},
		{name: "selected_fields", kind: 'o', sub: obsFields},
		obsS("application_id"), obsS("user_configs"), obsS("sub_type"), obsS("metric_type"), obsS("units_of_measure"),
		{name: "selected_labels", kind: 'X'}}

	obsPanelVis = []obsField{obsReqS("id"), obsReqS("savedVisualizationId"),
		{name: "x", kind: 'i', required: true}, {name: "y", kind: 'i', required: true},
		{name: "w", kind: 'i', required: true}, {name: "h", kind: 'i', required: true}}
	obsOperationalPanel = []obsField{obsS("name"),
		{name: "visualizations", kind: 'A', sub: obsPanelVis},
		{name: "timeRange", kind: 'o', sub: []obsField{obsReqS("to"), obsReqS("from")}},
		{name: "queryFilter", kind: 'o', sub: []obsField{obsReqS("query"), obsReqS("language")}},
		obsS("applicationId")}

	obsTimestamp = []obsField{obsS("name"), obsS("index"), obsS("type"), obsS("dsl_type")}

	obsParagraph = []obsField{
		{name: "output", kind: 'A', required: true, sub: []obsField{obsReqS("result"), obsReqS("outputType"), obsReqS("execution_time")}},
		{name: "input", kind: 'o', required: true, sub: []obsField{obsReqS("inputText"), obsReqS("inputType")}},
		obsReqS("dateCreated"), obsReqS("dateModified"), obsReqS("id")}
	obsNotebook = []obsField{obsS("name"), obsS("dateCreated"), obsS("dateModified"), obsS("backend"),
		{name: "paragraphs", kind: 'A', sub: obsParagraph}}

	obsApplication = []obsField{obsS("name"), obsS("description"), obsS("baseQuery"),
		{name: "servicesEntities", kind: 'L'}, {name: "traceGroups", kind: 'L'},
		obsS("panelId"), obsS("availabilityVisId")}
)

// osObsTypes are the object types by their tags.
var osObsTypes = []struct {
	tag    string
	fields []obsField
}{
	{"notebook", obsNotebook},
	{"savedQuery", obsSavedQuery},
	{"savedVisualization", obsSavedVisualization},
	{"operationalPanel", obsOperationalPanel},
	{"application", obsApplication},
	{"timestamp", obsTimestamp},
}

func osObsModel(tag string) []obsField {
	for _, t := range osObsTypes {
		if t.tag == tag {
			return t.fields
		}
	}
	return nil
}

// obsText is Jackson's text(): scalars as written, else an error.
func obsText(v *obsV) (string, *esError) {
	switch v.kind {
	case 's', 'n', 'b':
		return v.s, nil
	}
	return "", esErr(500, "illegal_state_exception", "Can't get text on a %s", v.tokenName())
}

// obsInt is Jackson's intValue(): numbers truncate, strings parse.
func obsInt(v *obsV) (int64, *esError) {
	switch v.kind {
	case 'n':
		f, err := strconv.ParseFloat(v.s, 64)
		if err != nil {
			return 0, esErr(400, "input_coercion_exception", "Numeric value (%s) out of range of int", v.s)
		}
		return int64(math.Trunc(f)), nil
	case 's':
		n, err := strconv.ParseInt(strings.TrimSpace(v.s), 10, 32)
		if err != nil {
			return 0, esErr(400, "number_format_exception", "For input string: \"%s\"", v.s)
		}
		return n, nil
	}
	return 0, esErr(400, "input_coercion_exception", "Current token (%s) not numeric, cannot use numeric value accessors", v.tokenName())
}

// obsParse reads v as an object of the model: unknown fields are skipped,
// the result is in model order.
func obsParse(v *obsV, model []obsField) (obsObj, *esError) {
	if v.kind != 'o' {
		return nil, obsExpect("START_OBJECT", v)
	}
	got := map[string]any{}
	for i, k := range v.keys {
		var f *obsField
		for j := range model {
			if model[j].name == k {
				f = &model[j]
				break
			}
		}
		if f == nil {
			continue
		}
		c := v.vals[i]
		var val any
		var e *esError
		switch f.kind {
		case 's':
			val, e = obsText(c)
		case 'i':
			val, e = obsInt(c)
		case 'L':
			if c.kind != 'a' {
				return nil, obsExpect("START_ARRAY", c)
			}
			l := []any{}
			for _, x := range c.vals {
				s, e := obsText(x)
				if e != nil {
					return nil, e
				}
				l = append(l, s)
			}
			val = l
		case 'o':
			val, e = obsParse(c, f.sub)
		case 'A':
			if c.kind != 'a' {
				return nil, obsExpect("START_ARRAY", c)
			}
			l := []any{}
			for _, x := range c.vals {
				o, e := obsParse(x, f.sub)
				if e != nil {
					return nil, e
				}
				l = append(l, o)
			}
			val = l
		case 'X':
			if c.kind != 'a' {
				return nil, obsExpect("START_ARRAY", c)
			}
			return nil, esErr(400, "illegal_argument_exception", "labels field absent")
		}
		if e != nil {
			return nil, e
		}
		got[k] = val
	}
	out := obsObj{}
	for _, f := range model {
		if x, ok := got[f.name]; ok {
			out = append(out, obsKV{f.name, x})
		} else if f.required {
			return nil, esErr(400, "illegal_argument_exception", "%s field absent", f.name)
		}
	}
	return out, nil
}

// obsBody parses a create or update body: an optional objectId and the
// object under its type's tag (the first tag wins).
func obsBody(q *esReq) (id, tag string, data obsObj, err error) {
	if len(bytes.TrimSpace(q.body)) == 0 {
		return "", "", nil, esErr(400, "parse_exception", "request body is required")
	}
	v, err := obsDecode(q.body)
	if err != nil {
		return "", "", nil, err
	}
	if v.kind != 'o' {
		return "", "", nil, obsExpect("START_OBJECT", v)
	}
	for i, k := range v.keys {
		c := v.vals[i]
		if k == "objectId" {
			s, e := obsText(c)
			if e != nil {
				return "", "", nil, e
			}
			id = s
			continue
		}
		m := osObsModel(k)
		if m == nil || tag != "" {
			continue
		}
		o, e := obsParse(c, m)
		if e != nil {
			return "", "", nil, e
		}
		tag, data = k, o
	}
	if tag == "" {
		return "", "", nil, esErr(400, "illegal_argument_exception", "Object type field absent")
	}
	return id, tag, data, nil
}

// ---------------- the index, through the document API ----------------

type obsRec struct {
	h    http.Header
	code int
	buf  bytes.Buffer
}

func (r *obsRec) Header() http.Header { return r.h }
func (r *obsRec) Write(b []byte) (int, error) {
	return r.buf.Write(b)
}
func (r *obsRec) WriteHeader(c int) { r.code = c }

// obsCall serves an internal request on Brief's own API.
func (a *esAPI) obsCall(ctx context.Context, method, path string, body any) (int, map[string]any, error) {
	var rd io.Reader
	if body != nil {
		b, err := json.Marshal(body)
		if err != nil {
			return 0, nil, err
		}
		rd = bytes.NewReader(b)
	}
	req, err := http.NewRequestWithContext(ctx, method, path, rd)
	if err != nil {
		return 0, nil, err
	}
	if body != nil {
		req.Header.Set("Content-Type", "application/json")
	}
	rec := &obsRec{h: http.Header{}, code: 200}
	a.ServeHTTP(rec, req)
	m := map[string]any{}
	if rec.buf.Len() > 0 {
		d := json.NewDecoder(&rec.buf)
		d.UseNumber()
		if err := d.Decode(&m); err != nil {
			return 0, nil, fmt.Errorf("observability: internal %s %s: %v", method, path, err)
		}
	}
	return rec.code, m, nil
}

// obsCallErr is the error of a failed internal call.
func obsCallErr(code int, m map[string]any) *esError {
	typ, _ := obsGet(m, "error.type").(string)
	reason, _ := obsGet(m, "error.reason").(string)
	if typ == "" {
		typ, reason = "exception", fmt.Sprint(m)
	}
	return esErr(code, typ, "%s", reason)
}

func obsDocPath(id string) string {
	return "/" + osObsIndex + "/_doc/" + url.PathEscape(id)
}

var osObsMapping = map[string]any{
	"dynamic": "false",
	"properties": func() map[string]any {
		p := map[string]any{
			"lastUpdatedTimeMs": map[string]any{"type": "date", "format": "epoch_millis"},
			"createdTimeMs":     map[string]any{"type": "date", "format": "epoch_millis"},
			"tenant":            map[string]any{"type": "keyword"},
			"access":            map[string]any{"type": "keyword"},
			"type":              map[string]any{"type": "keyword"},
		}
		for _, t := range osObsTypes {
			p[t.tag] = map[string]any{"type": "object", "properties": map[string]any{
				"name": map[string]any{"type": "text", "fields": map[string]any{"keyword": map[string]any{"type": "keyword"}}}}}
		}
		return p
	}(),
}

// obsEnsureIndex creates the plugin's index, with its settings and
// mapping, unless it exists.
func (a *esAPI) obsEnsureIndex(ctx context.Context) error {
	code, _, err := a.obsCall(ctx, "HEAD", "/"+osObsIndex, nil)
	if err != nil || code == 200 {
		return err
	}
	code, m, err := a.obsCall(ctx, "PUT", "/"+osObsIndex, map[string]any{
		"settings": map[string]any{"index": map[string]any{"number_of_shards": 1, "number_of_replicas": 0}},
		"mappings": osObsMapping,
	})
	if err != nil {
		return err
	}
	if code != 200 && obsGet(m, "error.type") != "resource_already_exists_exception" {
		return obsCallErr(code, m)
	}
	return nil
}

func obsNotFound(id string) *esError {
	return esErr(404, "status_exception", "ObservabilityObject %s not found", id)
}

// obsGetDoc reads one stored object; nil when there is none.
func (a *esAPI) obsGetDoc(ctx context.Context, id string) (map[string]any, error) {
	code, m, err := a.obsCall(ctx, "GET", obsDocPath(id), nil)
	if err != nil {
		return nil, err
	}
	if code == 404 || m["found"] == false {
		return nil, nil
	}
	if code != 200 {
		return nil, obsCallErr(code, m)
	}
	src, _ := m["_source"].(map[string]any)
	return src, nil
}

// obsMget reads stored objects by id; missing ones are absent from the map.
func (a *esAPI) obsMget(ctx context.Context, ids []string) (map[string]map[string]any, error) {
	out := map[string]map[string]any{}
	code, m, err := a.obsCall(ctx, "POST", "/"+osObsIndex+"/_mget", map[string]any{"ids": ids})
	if err != nil {
		return nil, err
	}
	if code == 404 {
		return out, nil
	}
	if code != 200 {
		return nil, obsCallErr(code, m)
	}
	docs, _ := m["docs"].([]any)
	for _, d := range docs {
		dm, _ := d.(map[string]any)
		if dm["found"] != true {
			continue
		}
		id, _ := dm["_id"].(string)
		src, _ := dm["_source"].(map[string]any)
		out[id] = src
	}
	return out, nil
}

// obsStoredTag is the type of a stored object.
func obsStoredTag(src map[string]any) string {
	for _, t := range osObsTypes {
		if _, ok := src[t.tag]; ok {
			return t.tag
		}
	}
	return ""
}

// obsObject is a stored object as the plugin returns it.
func obsObject(id string, src map[string]any) obsObj {
	num := func(k string) any {
		if n, ok := src[k].(json.Number); ok {
			if i, err := n.Int64(); err == nil {
				return i
			}
			return n
		}
		return src[k]
	}
	tenant, _ := src["tenant"].(string)
	o := obsObj{{"objectId", id}, {"lastUpdatedTimeMs", num("lastUpdatedTimeMs")}, {"createdTimeMs", num("createdTimeMs")}, {"tenant", tenant}}
	if tag := obsStoredTag(src); tag != "" {
		data, e := obsParse(obsFromAny(src[tag]), osObsModel(tag))
		if e != nil {
			data = obsObj{}
		}
		o = append(o, obsKV{tag, data})
	}
	return o
}

func obsList(from int, total int64, rel string, objs []any) obsObj {
	if objs == nil {
		objs = []any{}
	}
	return obsObj{{"startIndex", from}, {"totalHits", total}, {"totalHitRelation", rel}, {"observabilityObjectList", objs}}
}

// ---------------- handlers ----------------

// obsAutoID makes a 20-character URL-safe id, time-ordered, the shape of
// the ids OpenSearch gives the plugin's documents.
func obsAutoID() string {
	var b [15]byte
	binary.BigEndian.PutUint64(b[:8], uint64(time.Now().UnixMicro()))
	rand.Read(b[8:])
	return base64.RawURLEncoding.EncodeToString(b[:])
}

func (a *esAPI) osObsCreate(q *esReq) error {
	id, tag, data, err := obsBody(q)
	if err != nil {
		return err
	}
	if id == "" {
		id = obsAutoID()
	}
	if err := a.obsEnsureIndex(q.ctx); err != nil {
		return err
	}
	now := time.Now().UnixMilli()
	doc := obsObj{{"lastUpdatedTimeMs", now}, {"createdTimeMs", now}, {"tenant", ""}, {tag, data}}
	code, m, err := a.obsCall(q.ctx, "PUT", "/"+osObsIndex+"/_create/"+url.PathEscape(id)+"?refresh=true", doc)
	if err != nil {
		return err
	}
	if code == 409 {
		e := obsCallErr(code, m)
		e.Type = "status_exception"
		return e
	}
	if code >= 300 {
		return obsCallErr(code, m)
	}
	return q.ok(obsObj{{"objectId", id}})
}

func (a *esAPI) osObsUpdate(q *esReq) error {
	id := q.vars["objectId"]
	_, tag, data, err := obsBody(q)
	if err != nil {
		return err
	}
	cur, err := a.obsGetDoc(q.ctx, id)
	if err != nil {
		return err
	}
	if cur == nil {
		return obsNotFound(id)
	}
	if obsStoredTag(cur) != tag {
		return esErr(409, "status_exception", "Object type cannot be changed after creation")
	}
	created := cur["createdTimeMs"]
	tenant, _ := cur["tenant"].(string)
	doc := obsObj{{"lastUpdatedTimeMs", time.Now().UnixMilli()}, {"createdTimeMs", created}, {"tenant", tenant}, {tag, data}}
	code, m, err := a.obsCall(q.ctx, "PUT", obsDocPath(id)+"?refresh=true", doc)
	if err != nil {
		return err
	}
	if code >= 300 {
		return obsCallErr(code, m)
	}
	return q.ok(obsObj{{"objectId", id}})
}

func (a *esAPI) osObsGetOne(q *esReq) error {
	id := q.vars["objectId"]
	src, err := a.obsGetDoc(q.ctx, id)
	if err != nil {
		return err
	}
	if src == nil {
		return obsNotFound(id)
	}
	return q.ok(obsList(0, 1, "eq", []any{obsObject(id, src)}))
}

// obsIDList reads a comma-separated id list as a set, in order.
func obsIDList(s string, more ...string) []string {
	var ids []string
	seen := map[string]bool{}
	for _, id := range append(strings.Split(s, ","), more...) {
		if id == "" || seen[id] {
			continue
		}
		seen[id] = true
		ids = append(ids, id)
	}
	return ids
}

func obsMissing(ids []string, docs map[string]map[string]any) *esError {
	var miss []string
	for _, id := range ids {
		if docs[id] == nil {
			miss = append(miss, id)
		}
	}
	if len(miss) == 0 {
		return nil
	}
	return obsNotFound("[" + strings.Join(miss, ", ") + "]")
}

// allShardsFailed is how the plugin reports a search OpenSearch refused.
func allShardsFailed() *esError { return esErr(500, "status_exception", "all shards failed") }

func (a *esAPI) osObsList(q *esReq) error {
	order := "asc"
	if s, ok := q.params["sortOrder"]; ok {
		switch v := strings.ToLower(s[0]); v {
		case "asc", "desc":
			order = v
		default:
			return esErr(400, "illegal_argument_exception", "No enum constant org.opensearch.search.sort.SortOrder.%s", strings.ToUpper(s[0]))
		}
	}
	from, size := 0, osObsDefaultMax
	if n, err := strconv.Atoi(q.param("fromIndex")); err == nil {
		from = n
	}
	if n, err := strconv.Atoi(q.param("maxItems")); err == nil {
		size = n
	}
	var bad []string
	if from < 0 {
		bad = append(bad, "fromIndex is -ve")
	}
	if size <= 0 {
		bad = append(bad, "maxItems is not +ve")
	}
	if len(bad) > 0 {
		msg := "Validation Failed: "
		for i, b := range bad {
			msg += fmt.Sprintf("%d: %s;", i+1, b)
		}
		return esErr(400, "action_request_validation_exception", "%s", msg)
	}

	// by id: the filters do not apply
	_, hasList := q.params["objectIdList"]
	_, hasID := q.params["objectId"]
	if hasList || hasID {
		var more []string
		if hasID {
			more = []string{q.param("objectId")}
		}
		ids := obsIDList(q.param("objectIdList"), more...)
		docs, err := a.obsMget(q.ctx, ids)
		if err != nil {
			return err
		}
		if e := obsMissing(ids, docs); e != nil {
			return e
		}
		var objs []any
		for _, id := range ids {
			objs = append(objs, obsObject(id, docs[id]))
		}
		return q.ok(obsList(0, int64(len(objs)), "eq", objs))
	}

	// the search the plugin's ObservabilityQueryHelper builds: the type
	// filter and the name match share one bool's should, with
	// minimum_should_match 1
	var types []string
	if s, ok := q.params["objectType"]; ok {
		for _, t := range strings.Split(s[0], ",") {
			if osObsModel(t) == nil {
				t = "none" // ObservabilityObjectType.NONE: matches nothing
			}
			types = append(types, t)
		}
	}
	prefixes := types
	if len(prefixes) == 0 {
		for _, t := range osObsTypes {
			prefixes = append(prefixes, t.tag)
		}
	}
	var sort []any
	switch f := q.param("sortField"); f {
	case "":
		sort = append(sort, map[string]any{"lastUpdatedTimeMs": map[string]any{"order": order}})
	case "lastUpdatedTimeMs", "createdTimeMs":
		sort = append(sort, map[string]any{f: map[string]any{"order": order}})
	case "name":
		for _, t := range types {
			if t != "none" {
				sort = append(sort, map[string]any{t + ".name.keyword": map[string]any{"order": order}})
			}
		}
	default:
		return esErr(406, "status_exception", "Field %s not acceptable", f)
	}
	should, filter := []any{}, []any{}
	for _, t := range types {
		should = append(should, map[string]any{"exists": map[string]any{"field": t + ".name"}})
	}
	for _, k := range []string{"query", "lastUpdatedTimeMs", "createdTimeMs", "name"} {
		vs, ok := q.params[k]
		if !ok {
			continue
		}
		v := vs[0]
		switch k {
		case "query":
			var fields []any
			for _, p := range prefixes {
				fields = append(fields, p+".name")
			}
			filter = append(filter, map[string]any{"query_string": map[string]any{"query": v, "fields": fields}})
		case "name":
			for _, p := range prefixes {
				should = append(should, map[string]any{"match": map[string]any{p + ".name": map[string]any{"query": v, "operator": "and"}}})
			}
		default:
			parts := strings.Split(v, "..")
			if len(parts) > 2 {
				return esErr(406, "status_exception", "Invalid Range format %s, allowed format 'exact' or 'from..to'", v)
			}
			for _, p := range parts {
				if _, err := strconv.ParseInt(p, 10, 64); err != nil {
					return allShardsFailed()
				}
			}
			filter = append(filter, map[string]any{"range": map[string]any{k: map[string]any{"gte": parts[0], "lte": parts[len(parts)-1]}}})
		}
	}
	if from+size > 10000 { // the index's max_result_window
		return allShardsFailed()
	}
	bq := map[string]any{"filter": filter, "should": should}
	if len(should) > 0 {
		bq["minimum_should_match"] = 1
	}
	body := map[string]any{"from": from, "size": size, "track_total_hits": true, "query": map[string]any{"bool": bq}}
	if len(sort) > 0 {
		body["sort"] = sort
	}
	code, m, err := a.obsCall(q.ctx, "POST", "/"+osObsIndex+"/_search", body)
	if err != nil {
		return err
	}
	if code == 404 {
		return q.ok(obsList(from, 0, "eq", nil))
	}
	if code != 200 {
		return allShardsFailed()
	}
	var total int64
	if n, ok := obsGet(m, "hits.total.value").(json.Number); ok {
		total, _ = n.Int64()
	}
	rel, _ := obsGet(m, "hits.total.relation").(string)
	if rel == "" {
		rel = "eq"
	}
	var objs []any
	hits, _ := obsGet(m, "hits.hits").([]any)
	for _, h := range hits {
		hm, _ := h.(map[string]any)
		id, _ := hm["_id"].(string)
		src, _ := hm["_source"].(map[string]any)
		objs = append(objs, obsObject(id, src))
	}
	return q.ok(obsList(from, total, rel, objs))
}

func (a *esAPI) osObsDelete(q *esReq) error {
	var ids []string
	single := ""
	if id, ok := q.vars["objectId"]; ok {
		single = id
	} else if id := q.param("objectId"); id != "" {
		single = id
	}
	if single != "" {
		ids = []string{single}
	} else {
		ids = obsIDList(q.param("objectIdList"))
	}
	if len(ids) == 0 {
		q.w.Header().Set("Content-Type", "text/plain; charset=UTF-8")
		q.w.WriteHeader(400)
		_, err := io.WriteString(q.w, "either objectId or objectIdList is required")
		return err
	}
	docs, err := a.obsMget(q.ctx, ids)
	if err != nil {
		return err
	}
	if single != "" {
		if docs[single] == nil {
			return obsNotFound(single)
		}
	} else if e := obsMissing(ids, docs); e != nil {
		return e
	}
	res := obsObj{}
	for _, id := range ids {
		code, m, err := a.obsCall(q.ctx, "DELETE", obsDocPath(id)+"?refresh=true", nil)
		if err != nil {
			return err
		}
		if code == 404 {
			return obsNotFound(id)
		}
		if code >= 300 {
			return obsCallErr(code, m)
		}
		res = append(res, obsKV{id, "OK"})
	}
	return q.ok(obsObj{{"deleteResponseList", res}})
}

// obsGet walks a decoded JSON value by a dotted path (map keys, list
// indices); nil when the path is absent.
func obsGet(v any, path string) any {
	for _, p := range strings.Split(path, ".") {
		switch x := v.(type) {
		case map[string]any:
			v = x[p]
		case []any:
			i, err := strconv.Atoi(p)
			if err != nil || i < 0 || i >= len(x) {
				return nil
			}
			v = x[i]
		default:
			return nil
		}
	}
	return v
}
