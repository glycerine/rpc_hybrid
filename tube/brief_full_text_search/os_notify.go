package brief

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/smtp"
	"net/url"
	"sort"
	"strconv"
	"strings"
	"sync"
	"time"
)

// The OpenSearch notifications plugin (opensearch-notifications and
// opensearch-notifications-core), OPENSEARCH_DASH_SPEC §6 item 4:
// channel configurations under /_plugins/_notifications/configs, the
// features and channels lists, test messages, and the delivery that
// alerting's actions use (os_alerting_run.go). Configs are documents of
// the hidden .opensearch-notifications-config index, with the plugin's
// mapping and document shape ({metadata, config}). Webhook-like channels
// (webhook, slack, chime, microsoft_teams) are delivered over HTTP and
// email through an smtp_account over SMTP; SNS and SES fail as they do on
// a server without AWS credentials. Shapes, statuses and reasons are
// pinned against OpenSearch 3.10.1 (os_notify_test.go,
// test_vectors/os_notifications/).

const notifyIndex = ".opensearch-notifications-config"

// notifyTypes are the plugin's allowed_config_types, in its order.
var notifyTypes = []string{"slack", "chime", "microsoft_teams", "webhook", "email", "sns", "ses_account", "smtp_account", "email_group"}

// notifyChannelTypes are the types the channels list shows.
var notifyChannelTypes = map[string]bool{"slack": true, "chime": true, "microsoft_teams": true, "webhook": true, "email": true, "sns": true}

func init() {
	esRouteHooks = append(esRouteHooks, registerOSNotify)
	osRegisterPlugin(osPlugin{Component: "opensearch-notifications", Description: "OpenSearch Notifications Plugin"})
	osRegisterPlugin(osPlugin{Component: "opensearch-notifications-core", Description: "OpenSearch Notifications Core Plugin"})
}

func registerOSNotify(a *esAPI) {
	const base = "/_plugins/_notifications"
	const listParams = "config_id config_id_list from_index max_items sort_order sort_field config_type is_enabled name description " +
		"last_updated_time_ms created_time_ms query text_query slack.url chime.url microsoft_teams.url webhook.url smtp_account.host " +
		"smtp_account.from_address smtp_account.method sns.topic_arn sns.role_arn ses_account.region ses_account.role_arn ses_account.from_address"
	a.route("POST", base+"/configs", "", osObsOnly(a.notifyCreate))
	a.route("PUT", base+"/configs/{configID}", "", osObsOnly(a.notifyUpdate))
	a.route("GET", base+"/configs/{configID}", "", osObsOnly(a.notifyGetOne))
	a.route("GET", base+"/configs", listParams, osObsOnly(a.notifyList))
	a.route("DELETE", base+"/configs/{configID}", "", osObsOnly(a.notifyDelete))
	a.route("DELETE", base+"/configs", "config_id config_id_list", osObsOnly(a.notifyDelete))
	a.route("GET", base+"/features", "", osObsOnly(a.notifyFeatures))
	a.route("GET", base+"/channels", "", osObsOnly(a.notifyChannels))
	a.route("GET,POST", base+"/feature/test/{configID}", "", osObsOnly(a.notifyTest))
}

// ---------------- system-index storage shared with alerting ----------------

// plgIndex is a plugin's system index: its settings and mapping.
type plgIndex struct {
	name     string
	settings map[string]string
	mappings map[string]any
	aliases  map[string]any
}

// plgEnsureLocks holds each API's lock that serializes creating its
// plugins' system indices. One lock per API, not per process: a create
// stuck on one cluster must not stop another's.
var plgEnsureLocks sync.Map // *esAPI -> *sync.Mutex

func plgEnsureLock(a *esAPI) *sync.Mutex {
	v, _ := plgEnsureLocks.LoadOrStore(a, &sync.Mutex{})
	return v.(*sync.Mutex)
}

// plgEnsure creates the index unless it exists.
func (a *esAPI) plgEnsure(ctx context.Context, ix *plgIndex) error {
	if a.n.curView().catalog[ix.name] != nil {
		return nil
	}
	mu := plgEnsureLock(a)
	mu.Lock()
	defer mu.Unlock()
	if a.n.curView().catalog[ix.name] != nil {
		return nil
	}
	set := map[string]string{"index.hidden": "true", "index.number_of_shards": "1"}
	for k, v := range ix.settings {
		set[k] = v
	}
	err := a.createIndex(ctx, ix.name, &esIndexDef{Settings: set, Mappings: cloneMap(ix.mappings)}, ix.aliases)
	var ee *esError
	if errors.As(err, &ee) && ee.Type == "resource_already_exists_exception" {
		return nil
	}
	return err
}

// plgGet reads a doc: nil when it or the index is missing.
func (a *esAPI) plgGet(ctx context.Context, index, id string) (*DocRec, map[string]any, error) {
	if a.n.curView().catalog[index] == nil {
		return nil, nil, nil
	}
	d, err := a.n.Get(ctx, index, id)
	if errors.Is(err, ErrNotFound) {
		return nil, nil, nil
	}
	if err != nil || d == nil {
		return nil, nil, err
	}
	var m map[string]any
	if err := decodeJSONNumber(d.Source, &m); err != nil {
		return nil, nil, err
	}
	return d, m, nil
}

// plgWrite writes a doc (op OpIndex or OpCreate); ifSeq is Brief's.
func (a *esAPI) plgWrite(ctx context.Context, ix *plgIndex, op, id string, src any, ifSeq *uint64, ifTerm *int64) (*esWriteItem, error) {
	if err := a.plgEnsure(ctx, ix); err != nil {
		return nil, err
	}
	m, _ := normalizeJSON(toPlain(src)).(map[string]any)
	it := &esWriteItem{op: op, target: ix.name, id: id, source: m, ifSeq: ifSeq, ifTerm: ifTerm}
	if err := a.writeItems(ctx, []*esWriteItem{it}); err != nil {
		return nil, err
	}
	if it.err != nil {
		return it, it.err
	}
	return it, nil
}

// plgDelete deletes a doc; a missing one is it.res.Status 404.
func (a *esAPI) plgDelete(ctx context.Context, index, id string) (*esWriteItem, error) {
	it := &esWriteItem{op: OpDelete, target: index, id: id}
	if err := a.writeItems(ctx, []*esWriteItem{it}); err != nil {
		return nil, err
	}
	return it, nil
}

// plgSearch runs a search on Brief's own API (hidden indices included).
func (a *esAPI) plgSearch(ctx context.Context, index string, body map[string]any) (int, map[string]any, error) {
	return a.obsCall(ctx, "POST", "/"+index+"/_search?expand_wildcards=all&ignore_unavailable=true&allow_no_indices=true", body)
}

// plgHits are the hits of a search response.
func plgHits(m map[string]any) []map[string]any {
	l, _ := obsGet(m, "hits.hits").([]any)
	out := make([]map[string]any, 0, len(l))
	for _, h := range l {
		if hm, ok := h.(map[string]any); ok {
			out = append(out, hm)
		}
	}
	return out
}

// plgNow is wall time in epoch millis, through the alerting clock (tests
// move it).
func (a *esAPI) plgNow() int64 { return a.alertNow().UnixMilli() }

// ---------------- configs ----------------

var notifyIdx = &plgIndex{
	name:     notifyIndex,
	settings: map[string]string{"index.auto_expand_replicas": "0-2"},
	mappings: mustJSONMap(`{"dynamic":"false","_meta":{"schema_version":3},"properties":{"all_shared_principals":{"type":"keyword"},
"config":{"properties":{"chime":{"properties":{"url":{"type":"text","fields":{"keyword":{"type":"keyword"}}}}},"config_type":{"type":"keyword"},
"description":{"type":"text","fields":{"keyword":{"type":"keyword"}}},"email":{"properties":{"email_account_id":{"type":"keyword"},"email_group_id_list":{"type":"keyword"},
"recipient_list":{"type":"nested","properties":{"recipient":{"type":"text","fields":{"keyword":{"type":"keyword"}}}}}}},
"email_group":{"properties":{"recipient_list":{"type":"nested","properties":{"recipient":{"type":"text","fields":{"keyword":{"type":"keyword"}}}}}}},
"is_enabled":{"type":"boolean"},"microsoft_teams":{"properties":{"url":{"type":"text","fields":{"keyword":{"type":"keyword"}}}}},
"name":{"type":"text","fields":{"keyword":{"type":"keyword"}}},
"ses_account":{"properties":{"from_address":{"type":"text","fields":{"keyword":{"type":"keyword"}}},"region":{"type":"keyword"},"role_arn":{"type":"text","fields":{"keyword":{"type":"keyword"}}}}},
"slack":{"properties":{"url":{"type":"text","fields":{"keyword":{"type":"keyword"}}}}},
"smtp_account":{"properties":{"from_address":{"type":"text","fields":{"keyword":{"type":"keyword"}}},"host":{"type":"text","fields":{"keyword":{"type":"keyword"}}},"method":{"type":"keyword"},"port":{"type":"integer"}}},
"sns":{"properties":{"role_arn":{"type":"text","fields":{"keyword":{"type":"keyword"}}},"topic_arn":{"type":"text","fields":{"keyword":{"type":"keyword"}}}}},
"webhook":{"properties":{"header_params":{"type":"object"},"url":{"type":"text","fields":{"keyword":{"type":"keyword"}}}}}}},
"metadata":{"properties":{"access":{"type":"keyword"},"created_time_ms":{"type":"date","format":"epoch_millis"},"last_updated_time_ms":{"type":"date","format":"epoch_millis"}}}}}`),
}

func mustJSONMap(s string) map[string]any {
	var m map[string]any
	if err := decodeJSONNumber([]byte(s), &m); err != nil {
		panic(err)
	}
	return m
}

func notifyBad(format string, args ...any) *esError {
	return esErr(400, "illegal_argument_exception", format, args...)
}

func notifyStatus(code int, format string, args ...any) *esError {
	return esErr(code, "status_exception", format, args...)
}

// notifyTypeFields is each type's data in the plugin's field order.
var notifyTypeFields = map[string][]string{
	"slack":           {"url"},
	"chime":           {"url"},
	"microsoft_teams": {"url"},
	"webhook":         {"url", "header_params", "method"},
	"email":           {"email_account_id", "recipient_list", "email_group_id_list"},
	"sns":             {"topic_arn", "role_arn"},
	"ses_account":     {"region", "role_arn", "from_address"},
	"smtp_account":    {"host", "port", "method", "from_address"},
	"email_group":     {"recipient_list"},
}

// notifyParseConfig validates a request's "config" object and returns it
// in the plugin's stored shape.
func notifyParseConfig(v any) (*jmap, *esError) {
	c, ok := v.(map[string]any)
	if !ok {
		return nil, notifyBad("config field absent")
	}
	typ, _ := c["config_type"].(string)
	if typ == "" {
		return nil, notifyBad("config_type field absent")
	}
	name, _ := c["name"].(string)
	if name == "" {
		return nil, notifyBad("name field absent")
	}
	known := false
	for _, t := range notifyTypes {
		known = known || t == typ
	}
	desc, _ := c["description"].(string)
	enabled := true
	if b, ok := c["is_enabled"].(bool); ok {
		enabled = b
	}
	out := jmapOf("name", name, "description", desc, "config_type", typ, "is_enabled", enabled)
	if !known {
		return nil, notifyStatus(406, "NotificationConfig with type NONE is not acceptable")
	}
	data, ok := c[typ].(map[string]any)
	if !ok {
		return nil, notifyBad("ConfigType: %s and data doesn't match", typ)
	}
	d := newJmap()
	for _, f := range notifyTypeFields[typ] {
		if x, ok := data[f]; ok {
			d.set(f, x)
		}
	}
	switch typ {
	case "webhook", "slack", "chime", "microsoft_teams":
		u, _ := data["url"].(string)
		if u == "" {
			return nil, notifyBad("url field absent")
		}
		pu, err := url.Parse(u)
		if err != nil || pu.Scheme == "" {
			return nil, esErr(500, "malformed_u_r_l_exception", "no protocol: %s", u)
		}
		if pu.Scheme != "http" && pu.Scheme != "https" {
			return nil, notifyBad("Invalid URL or unsupported")
		}
		switch typ {
		case "slack":
			if !strings.Contains(u, "hooks.slack.com/services/") && !strings.Contains(u, "hooks.gov-slack.com/services/") {
				return nil, notifyStatus(400, `Wrong Slack url. Should contain "hooks.slack.com/services/" or "hooks.gov-slack.com/services/"`)
			}
		case "chime":
			if !strings.Contains(u, "hooks.chime.aws/incomingwebhooks/") || !strings.Contains(u, "?token=") {
				return nil, notifyStatus(400, `Wrong Chime url. Should contain "hooks.chime.aws/incomingwebhooks/" and "?token="`)
			}
		case "microsoft_teams":
			h := pu.Hostname()
			ok := false
			for _, dom := range []string{"webhook.office.com", "powerplatform.com", "logic.azure.com"} {
				ok = ok || h == dom || strings.HasSuffix(h, "."+dom)
			}
			if !ok {
				return nil, notifyStatus(400, "Wrong Microsoft Teams URL. Allowed domains: webhook.office.com, powerplatform.com, logic.azure.com")
			}
		case "webhook":
			hp, _ := data["header_params"].(map[string]any)
			if hp == nil {
				hp = map[string]any{}
			}
			m, _ := data["method"].(string)
			if m == "" {
				m = "POST"
			}
			m = strings.ToUpper(m)
			if m != "POST" && m != "PUT" && m != "PATCH" {
				return nil, notifyBad("Invalid method supplied. Only POST, PUT and PATCH are allowed")
			}
			d.set("header_params", hp).set("method", m)
		}
	case "smtp_account":
		if _, ok := data["host"].(string); !ok {
			return nil, notifyBad("host field absent")
		}
		if data["port"] == nil {
			return nil, notifyBad("port field absent")
		}
		if m, _ := data["method"].(string); m == "" {
			return nil, notifyBad("method field absent")
		}
		if _, ok := data["from_address"].(string); !ok {
			return nil, notifyBad("from_address field absent")
		}
	case "email":
		if _, ok := data["email_account_id"].(string); !ok {
			return nil, notifyBad("email_account_id field absent")
		}
		if _, ok := d.get("recipient_list"); !ok {
			d.set("recipient_list", []any{})
		}
		if _, ok := d.get("email_group_id_list"); !ok {
			d.set("email_group_id_list", []any{})
		}
	case "email_group":
		if _, ok := d.get("recipient_list"); !ok {
			d.set("recipient_list", []any{})
		}
	case "sns":
		if _, ok := data["topic_arn"].(string); !ok {
			return nil, notifyBad("topic_arn field absent")
		}
	}
	out.set(typ, d)
	return out, nil
}

// notifyRec is a stored config.
type notifyRec struct {
	id      string
	created int64
	updated int64
	config  map[string]any
}

func notifyRecOf(id string, src map[string]any) *notifyRec {
	r := &notifyRec{id: id}
	r.created, _ = jsonInt(obsGet(src, "metadata.created_time_ms"))
	r.updated, _ = jsonInt(obsGet(src, "metadata.last_updated_time_ms"))
	r.config, _ = src["config"].(map[string]any)
	return r
}

func jsonInt(v any) (int64, bool) {
	switch x := v.(type) {
	case json.Number:
		if n, err := x.Int64(); err == nil {
			return n, true
		}
		f, err := x.Float64()
		return int64(f), err == nil
	case float64:
		return int64(x), true
	case int64:
		return x, true
	case int:
		return int64(x), true
	}
	return 0, false
}

func (r *notifyRec) typ() string  { s, _ := r.config["config_type"].(string); return s }
func (r *notifyRec) name() string { s, _ := r.config["name"].(string); return s }
func (r *notifyRec) enabled() bool {
	b, ok := r.config["is_enabled"].(bool)
	return !ok || b
}

// render is the config in the plugin's field order.
func (r *notifyRec) render() *jmap {
	c := jmapOf("name", r.config["name"], "description", r.config["description"], "config_type", r.config["config_type"], "is_enabled", r.config["is_enabled"])
	typ := r.typ()
	if d, ok := r.config[typ].(map[string]any); ok {
		dd := newJmap()
		for _, f := range notifyTypeFields[typ] {
			if x, ok := d[f]; ok {
				dd.set(f, x)
			}
		}
		c.set(typ, dd)
	}
	return jmapOf("config_id", r.id, "last_updated_time_ms", r.updated, "created_time_ms", r.created, "config", c)
}

func notifyDoc(created, updated int64, cfg *jmap) *jmap {
	return jmapOf("metadata", jmapOf("last_updated_time_ms", updated, "created_time_ms", created, "access", []any{}), "config", cfg)
}

func notifyNotFound(id string) *esError {
	return notifyStatus(404, "NotificationConfig %s not found", id)
}

func (a *esAPI) notifyLoad(ctx context.Context, id string) (*notifyRec, *DocRec, error) {
	d, src, err := a.plgGet(ctx, notifyIndex, id)
	if err != nil || d == nil {
		return nil, nil, err
	}
	return notifyRecOf(id, src), d, nil
}

func (a *esAPI) notifyCreate(q *esReq) error {
	body, err := q.bodyMap()
	if err != nil {
		return err
	}
	cfg, e := notifyParseConfig(body["config"])
	if e != nil {
		return e
	}
	id := ""
	switch x := body["config_id"].(type) {
	case string:
		id = x
	case json.Number:
		id = x.String()
	}
	if id == "" {
		id = alertNewID()
	}
	now := a.plgNow()
	_, werr := a.plgWrite(q.ctx, notifyIdx, OpCreate, id, notifyDoc(now, now, cfg), nil, nil)
	if werr != nil {
		var ee *esError
		if errors.As(werr, &ee) && ee.Status == 409 {
			return notifyStatus(409, "Document version conflict putting %s in index %s", id, notifyIndex)
		}
		return werr
	}
	return q.ok(jmapOf("config_id", id))
}

func (a *esAPI) notifyUpdate(q *esReq) error {
	id := q.vars["configID"]
	body, err := q.bodyMap()
	if err != nil {
		return err
	}
	cfg, e := notifyParseConfig(body["config"])
	if e != nil {
		return e
	}
	cur, d, err := a.notifyLoad(q.ctx, id)
	if err != nil {
		return err
	}
	if cur == nil {
		return notifyNotFound(id)
	}
	if t, _ := cfg.get("config_type"); t != cur.typ() {
		return notifyStatus(409, "Config type cannot be changed after creation")
	}
	seq, term := d.Seq, d.Term
	if _, err := a.plgWrite(q.ctx, notifyIdx, OpIndex, id, notifyDoc(cur.created, a.plgNow(), cfg), &seq, &term); err != nil {
		return err
	}
	return q.ok(jmapOf("config_id", id))
}

func notifyListResp(from, total int, recs []*notifyRec) *jmap {
	l := make([]any, 0, len(recs))
	for _, r := range recs {
		l = append(l, r.render())
	}
	return jmapOf("start_index", from, "total_hits", total, "total_hit_relation", "eq", "config_list", l)
}

func (a *esAPI) notifyGetOne(q *esReq) error {
	id := q.vars["configID"]
	r, _, err := a.notifyLoad(q.ctx, id)
	if err != nil {
		return err
	}
	if r == nil {
		return notifyNotFound(id)
	}
	return q.ok(notifyListResp(0, 1, []*notifyRec{r}))
}

// notifyAll returns every stored config.
func (a *esAPI) notifyAll(ctx context.Context) ([]*notifyRec, error) {
	st, err := a.state(ctx)
	if err != nil {
		return nil, err
	}
	if st.indices[notifyIndex] == nil {
		return nil, nil
	}
	hits, err := a.scanAll(ctx, st, []string{notifyIndex}, map[string]any{"query": map[string]any{"match_all": map[string]any{}}})
	if err != nil {
		return nil, err
	}
	var out []*notifyRec
	for _, h := range hits {
		var m map[string]any
		if decodeJSONNumber(h.Doc.Source, &m) == nil {
			out = append(out, notifyRecOf(h.Doc.ID, m))
		}
	}
	sort.SliceStable(out, func(i, j int) bool { return out[i].created < out[j].created })
	return out, nil
}

func notifyIDList(q *esReq) []string {
	var ids []string
	for _, p := range []string{"config_id", "config_id_list"} {
		for _, s := range strings.Split(q.param(p), ",") {
			if s = strings.TrimSpace(s); s != "" {
				ids = append(ids, s)
			}
		}
	}
	return ids
}

func (a *esAPI) notifyList(q *esReq) error {
	if ids := notifyIDList(q); len(ids) > 0 {
		var recs []*notifyRec
		var missing []string
		for _, id := range ids {
			r, _, err := a.notifyLoad(q.ctx, id)
			if err != nil {
				return err
			}
			if r == nil {
				missing = append(missing, id)
				continue
			}
			recs = append(recs, r)
		}
		if len(missing) > 0 {
			return notifyStatus(404, "NotificationConfig [%s] not found", strings.Join(missing, ", "))
		}
		return q.ok(notifyListResp(0, len(recs), recs))
	}
	all, err := a.notifyAll(q.ctx)
	if err != nil {
		return err
	}
	var recs []*notifyRec
	for _, r := range all {
		if notifyMatches(q, r) {
			recs = append(recs, r)
		}
	}
	field := q.param("sort_field")
	desc := strings.EqualFold(q.param("sort_order"), "desc")
	key := func(r *notifyRec) string {
		switch field {
		case "name", "config.name", "config.name.keyword":
			return r.name()
		case "config_type", "config.config_type":
			return r.typ()
		case "description", "config.description":
			s, _ := r.config["description"].(string)
			return s
		case "created_time_ms":
			return fmt.Sprintf("%020d", r.created)
		}
		return fmt.Sprintf("%020d", r.updated)
	}
	sort.SliceStable(recs, func(i, j int) bool {
		if desc {
			return key(recs[i]) > key(recs[j])
		}
		return key(recs[i]) < key(recs[j])
	})
	from, _ := strconv.Atoi(q.param("from_index"))
	max := 100
	if s := q.param("max_items"); s != "" {
		max, _ = strconv.Atoi(s)
	}
	total := len(recs)
	recs = ismSlice(recs, from, max)
	return q.ok(notifyListResp(from, total, recs))
}

// notifyMatches applies the list filters: exact keyword filters and the
// free-text query over the text fields.
func notifyMatches(q *esReq, r *notifyRec) bool {
	textIn := func(hay, needle string) bool {
		return strings.Contains(strings.ToLower(hay), strings.ToLower(needle))
	}
	if v := q.param("config_type"); v != "" {
		ok := false
		for _, t := range strings.Split(v, ",") {
			ok = ok || t == r.typ()
		}
		if !ok {
			return false
		}
	}
	if v := q.param("is_enabled"); v != "" && strconv.FormatBool(r.enabled()) != v {
		return false
	}
	if v := q.param("name"); v != "" && !textIn(r.name(), v) {
		return false
	}
	if v := q.param("description"); v != "" {
		s, _ := r.config["description"].(string)
		if !textIn(s, v) {
			return false
		}
	}
	for _, p := range []string{"query", "text_query"} {
		v := q.param(p)
		if v == "" {
			continue
		}
		b, _ := json.Marshal(r.config)
		if !textIn(string(b), v) && !textIn(r.id, v) {
			return false
		}
	}
	return true
}

func (a *esAPI) notifyDelete(q *esReq) error {
	ids := notifyIDList(q)
	if id := q.vars["configID"]; id != "" {
		ids = []string{id}
	}
	if len(ids) == 0 {
		return notifyBad("config_id or config_id_list must be provided")
	}
	var missing []string
	for _, id := range ids {
		r, _, err := a.notifyLoad(q.ctx, id)
		if err != nil {
			return err
		}
		if r == nil {
			missing = append(missing, id)
		}
	}
	if len(missing) > 0 {
		if q.vars["configID"] != "" {
			return notifyNotFound(ids[0])
		}
		return notifyStatus(404, "NotificationConfig [%s] not found", strings.Join(missing, ", "))
	}
	res := newJmap()
	for _, id := range ids {
		if _, err := a.plgDelete(q.ctx, notifyIndex, id); err != nil {
			return err
		}
		res.set(id, "OK")
	}
	return q.ok(jmapOf("delete_response_list", res))
}

func (a *esAPI) notifyFeatures(q *esReq) error {
	l := make([]any, len(notifyTypes))
	for i, t := range notifyTypes {
		l[i] = t
	}
	return q.ok(jmapOf("allowed_config_type_list", l, "plugin_features", jmapOf("tooltip_support", "true")))
}

func (a *esAPI) notifyChannels(q *esReq) error {
	all, err := a.notifyAll(q.ctx)
	if err != nil {
		return err
	}
	var l []any
	for _, r := range all {
		if !notifyChannelTypes[r.typ()] {
			continue
		}
		l = append(l, jmapOf("config_id", r.id, "name", r.name(), "description", r.config["description"], "config_type", r.typ(), "is_enabled", r.enabled()))
	}
	if l == nil {
		l = []any{}
	}
	return q.ok(jmapOf("start_index", 0, "total_hits", len(l), "total_hit_relation", "eq", "channel_list", l))
}

// ---------------- delivery ----------------

// notifyMessage is what is sent: a title (alerting's subject) and a text.
type notifyMessage struct {
	title string
	text  string
}

// notifyStatusEntry is one channel's delivery status.
type notifyStatusEntry struct {
	configID, configType, configName string
	code                             int
	text                             string
	emails                           []*jmap // email_recipient_status
}

func (s *notifyStatusEntry) render() *jmap {
	em := make([]any, 0, len(s.emails))
	for _, e := range s.emails {
		em = append(em, e)
	}
	return jmapOf("config_id", s.configID, "config_type", s.configType, "config_name", s.configName,
		"email_recipient_status", em, "delivery_status", jmapOf("status_code", strconv.Itoa(s.code), "status_text", s.text))
}

// notifyResponse is the plugin's send response: event_source and
// status_list.
func notifyResponse(title, ref string, st *notifyStatusEntry) *jmap {
	return jmapOf("event_source", jmapOf("title", title, "reference_id", ref, "severity", "info", "tags", []any{}),
		"status_list", []any{st.render()})
}

// notifyFailure is the plugin's error for a failed delivery: the status
// list as the reason, with the delivery's status code.
func notifyFailure(st *notifyStatusEntry) *esError {
	b, _ := json.Marshal(st.render())
	return notifyStatus(st.code, `{"event_status_list": [%s]}`, b)
}

// notifyHTTPClient is the client deliveries use; tests may replace its
// transport.
var notifyHTTPClient = &http.Client{Timeout: 50 * time.Second}

// notifyDeliver sends msg through the config with id; the entry's code is
// 200 on success.
func (a *esAPI) notifyDeliver(ctx context.Context, id string, msg notifyMessage) *notifyStatusEntry {
	r, _, err := a.notifyLoad(ctx, id)
	if err != nil || r == nil {
		return &notifyStatusEntry{configID: id, configType: "none", configName: "invalid-config", code: 404, text: fmt.Sprintf("Channel %s not found", id)}
	}
	st := &notifyStatusEntry{configID: id, configType: r.typ(), configName: r.name()}
	if !r.enabled() {
		st.code, st.text = 423, "The channel is muted"
		return st
	}
	data, _ := r.config[r.typ()].(map[string]any)
	switch r.typ() {
	case "webhook", "slack", "chime", "microsoft_teams":
		st.code, st.text = notifyHTTP(ctx, r.typ(), data, msg)
	case "email":
		a.notifyEmail(ctx, data, msg, st)
	case "sns", "ses_account":
		st.code, st.text = 424, "Failed to send notification"
	default:
		st.code, st.text = 404, "Channel not found"
	}
	return st
}

// notifyHTTP posts msg to a webhook-like channel. A webhook gets the text
// as text/plain; slack, chime and teams get a JSON object with the title
// and the text (notifications-core's DestinationHttpClient).
func notifyHTTP(ctx context.Context, typ string, data map[string]any, msg notifyMessage) (int, string) {
	u, _ := data["url"].(string)
	method := "POST"
	body := msg.text
	ctype := "text/plain; charset=UTF-8"
	if typ != "webhook" {
		key := "text"
		if typ == "chime" {
			key = "Content"
		}
		full := msg.text
		if msg.title != "" {
			full = msg.title + "\n\n" + msg.text
		}
		b, _ := json.Marshal(map[string]string{key: full})
		body, ctype = string(b), "application/json; charset=UTF-8"
	} else if m, _ := data["method"].(string); m != "" {
		method = m
	}
	req, err := http.NewRequestWithContext(ctx, method, u, strings.NewReader(body))
	if err != nil {
		return 500, "Failed to send webhook message " + err.Error()
	}
	req.Header.Set("Content-Type", ctype)
	if hp, ok := data["header_params"].(map[string]any); ok {
		for k, v := range hp {
			req.Header.Set(k, fmt.Sprint(v))
		}
	}
	resp, err := notifyHTTPClient.Do(req)
	if err != nil {
		var oe *net.OpError
		if errors.As(err, &oe) && oe.Op == "dial" {
			return 500, fmt.Sprintf("Failed to send webhook message Connect to %s://%s failed: Connection refused (connect failed)", req.URL.Scheme, req.URL.Host)
		}
		return 500, "Failed to send webhook message " + err.Error()
	}
	defer resp.Body.Close()
	rb, _ := io.ReadAll(io.LimitReader(resp.Body, 1<<20))
	if resp.StatusCode >= 200 && resp.StatusCode < 300 {
		return resp.StatusCode, string(rb)
	}
	return resp.StatusCode, "Failed to send webhook message Failed: " + http.StatusText(resp.StatusCode)
}

// notifyEmail sends msg to an email channel's recipients through its
// smtp_account (method none; ssl and start_tls are not supported).
func (a *esAPI) notifyEmail(ctx context.Context, data map[string]any, msg notifyMessage, st *notifyStatusEntry) {
	acctID, _ := data["email_account_id"].(string)
	acct, _, _ := a.notifyLoad(ctx, acctID)
	var recips []string
	addList := func(l any) {
		ls, _ := l.([]any)
		for _, x := range ls {
			if m, ok := x.(map[string]any); ok {
				if s, _ := m["recipient"].(string); s != "" {
					recips = append(recips, s)
				}
			}
		}
	}
	addList(data["recipient_list"])
	if gl, ok := data["email_group_id_list"].([]any); ok {
		for _, g := range gl {
			gid, _ := g.(string)
			if gr, _, _ := a.notifyLoad(ctx, gid); gr != nil {
				if gd, ok := gr.config["email_group"].(map[string]any); ok {
					addList(gd["recipient_list"])
				}
			}
		}
	}
	if acct == nil || acct.typ() != "smtp_account" {
		st.code, st.text = 424, "Failed to send notification"
		return
	}
	ad, _ := acct.config["smtp_account"].(map[string]any)
	host, _ := ad["host"].(string)
	port, _ := jsonInt(ad["port"])
	from, _ := ad["from_address"].(string)
	st.code, st.text = 200, "Success"
	for _, rc := range recips {
		code, text := 200, "Success"
		if err := notifySMTP(host, int(port), from, rc, msg); err != nil {
			code, text = 503, err.Error()
		}
		st.emails = append(st.emails, jmapOf("recipient", rc, "delivery_status", jmapOf("status_code", strconv.Itoa(code), "status_text", text)))
		if code != 200 {
			st.code, st.text = code, text
		}
	}
}

func notifySMTP(host string, port int, from, to string, msg notifyMessage) error {
	addr := net.JoinHostPort(host, strconv.Itoa(port))
	conn, err := net.DialTimeout("tcp", addr, 5*time.Second)
	if err != nil {
		return fmt.Errorf("sendEmail Error, status:Couldn't connect to host, port: %s, %d; timeout -1", host, port)
	}
	c, err := smtp.NewClient(conn, host)
	if err != nil {
		conn.Close()
		return fmt.Errorf("sendEmail Error, status:%v", err)
	}
	defer c.Close()
	if err := c.Mail(from); err != nil {
		return fmt.Errorf("sendEmail Error, status:%v", err)
	}
	if err := c.Rcpt(to); err != nil {
		return fmt.Errorf("sendEmail Error, status:%v", err)
	}
	w, err := c.Data()
	if err != nil {
		return fmt.Errorf("sendEmail Error, status:%v", err)
	}
	fmt.Fprintf(w, "From: %s\r\nTo: %s\r\nSubject: %s\r\nContent-Type: text/plain; charset=UTF-8\r\n\r\n%s\r\n", from, to, msg.title, msg.text)
	if err := w.Close(); err != nil {
		return fmt.Errorf("sendEmail Error, status:%v", err)
	}
	return c.Quit()
}

func (a *esAPI) notifyTest(q *esReq) error {
	id := q.vars["configID"]
	r, _, err := a.notifyLoad(q.ctx, id)
	if err != nil {
		return err
	}
	if r != nil && !notifyChannelTypes[r.typ()] {
		return notifyFailure(&notifyStatusEntry{configID: id, configType: r.typ(), configName: r.name(), code: 404, text: "Channel not found"})
	}
	title := "Test Message Title-" + id
	st := a.notifyDeliver(q.ctx, id, notifyMessage{title: title, text: "Test message content body for config id " + id})
	if st.code < 200 || st.code > 299 {
		return notifyFailure(st)
	}
	return q.ok(notifyResponse(title, id, st))
}
