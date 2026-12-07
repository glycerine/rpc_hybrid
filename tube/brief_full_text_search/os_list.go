package brief

import (
	"context"
	"encoding/base64"
	"encoding/json"
	"sort"
	"strconv"
	"strings"
	"time"
)

// The paginated _list APIs (OpenSearch 3.10.1; OPENSEARCH_DASH_SPEC §7):
// /_list/indices and /_list/shards are _cat/indices and _cat/shards in
// pages. The full _cat/indices and _cat/shards tables (all of
// OpenSearch's columns, os_cat_more_cols.go) are built here and serve
// the _cat routes too in the OpenSearch dialect.
//
// Pages follow OpenSearch's IndexPaginationStrategy and
// ShardPaginationStrategy: indices ordered by creation time, then name
// (sort=desc reverses); next_token is base64 of "<creation ms>|<index>"
// (indices) or "<shard>|<creation ms>|<index>" (shards), the position of
// the last entry given. A token is a position, not a snapshot, so it
// stays valid when indices come and go: the next page starts after it.

func init() {
	esRouteHooks = append(esRouteHooks, func(a *esAPI) {
		const cat = "format h s v help local bytes time cluster_manager_timeout"
		const idx = cat + " health pri include_unloaded_segments expand_wildcards"
		const list = " next_token size sort"
		a.route("GET", "/_list", "", a.listRoutes)
		a.route("GET", "/_list/indices", idx+list, a.listIndices)
		a.route("GET", "/_list/indices/{index}", idx+list, a.listIndices)
		a.route("GET", "/_list/shards", cat+list, a.listShards)
		a.route("GET", "/_list/shards/{index}", cat+list, a.listShards)
	})
}

// Page sizes [os: RestListIndicesAction, RestListShardsAction].
const (
	osListIndicesDefPage = 500
	osListIndicesMaxPage = 5000
	osListShardsMaxPage  = 20000
)

// osListShardsMinPage is also the default; a var so tests can page small.
var osListShardsMinPage = 2000

func (a *esAPI) listRoutes(q *esReq) error {
	return q.osText(":‑|\n/_list/indices\n/_list/indices/{index}\n/_list/shards\n/_list/shards/{index}\n")
}

func osTainted() error {
	return esErr(400, "parse_exception", "Parameter [next_token] has been tainted and is incorrect. Please provide a valid [next_token].")
}

// osListToken decodes a next_token into its n "|"-separated parts, as
// Java's split does (trailing empty parts dropped).
func osListToken(tok string, n int) ([]string, error) {
	b, err := base64.StdEncoding.DecodeString(tok)
	if err != nil || tok == "" {
		return nil, osTainted()
	}
	parts := strings.Split(string(b), "|")
	for len(parts) > 0 && parts[len(parts)-1] == "" {
		parts = parts[:len(parts)-1]
	}
	if len(parts) != n {
		return nil, osTainted()
	}
	return parts, nil
}

// osListParams reads size, sort and next_token.
type osListParams struct {
	size  int
	desc  bool
	token []string // nil on the first page
	ctime int64    // the token's creation time
}

func (q *esReq) osListParams(def, min, maxSize, tokenParts int) (*osListParams, error) {
	p := &osListParams{}
	var err error
	if p.size, err = q.intParam("size", def); err != nil {
		return nil, err
	}
	switch {
	case p.size <= 0:
		return nil, esErr(400, "illegal_argument_exception", "size must be greater than zero")
	case p.size < min:
		return nil, esErr(400, "illegal_argument_exception", "size should at least be [%d]", min)
	case p.size > maxSize:
		return nil, esErr(400, "illegal_argument_exception", "size should be less than [%d]", maxSize)
	}
	switch q.param("sort") {
	case "", "asc":
	case "desc":
		p.desc = true
	default:
		return nil, esErr(400, "illegal_argument_exception", "value of sort can either be asc or desc")
	}
	if _, ok := q.params["next_token"]; ok {
		if p.token, err = osListToken(q.param("next_token"), tokenParts); err != nil {
			return nil, err
		}
		ct := p.token[tokenParts-2]
		if p.ctime, err = strconv.ParseInt(ct, 10, 64); err != nil || p.ctime <= 0 {
			return nil, osTainted()
		}
		if tokenParts == 3 {
			if s, err := strconv.Atoi(p.token[0]); err != nil || s < 0 {
				return nil, osTainted()
			}
		}
	}
	return p, nil
}

// osListIndex is an index in pagination order.
type osListIndex struct {
	name  string
	m     *IndexMeta
	ctime int64
}

// osIndexOrder resolves expr and orders the indices by creation time,
// then name; desc reverses.
func (a *esAPI) osIndexOrder(q *esReq, st *esState, desc bool) ([]osListIndex, error) {
	names, err := st.resolve(q.vars["index"], q.resolveOpts(false, true))
	if err != nil {
		return nil, err
	}
	var out []osListIndex
	for _, n := range names {
		if m := st.indices[n]; m != nil {
			out = append(out, osListIndex{n, m, m.Created.UnixMilli()})
		}
	}
	sort.Slice(out, func(i, j int) bool {
		x, y := out[i], out[j]
		if desc {
			x, y = y, x
		}
		if x.ctime != y.ctime {
			return x.ctime < y.ctime
		}
		return x.name < y.name
	})
	return out, nil
}

// after reports whether x comes after the position (ctime, name).
func (x osListIndex) after(ctime int64, name string, desc bool) bool {
	c := x.ctime - ctime
	if c == 0 {
		c = int64(strings.Compare(x.name, name))
	}
	if desc {
		return c < 0
	}
	return c > 0
}

func osListTok(parts ...string) string {
	return base64.StdEncoding.EncodeToString([]byte(strings.Join(parts, "|")))
}

// osListOut renders a page: {"next_token":..,key:[rows]}, or the table
// followed by "next_token <tok>".
func (q *esReq) osListOut(t *osCatTable, key string, next string) error {
	rows, text, isJSON, err := q.osCatOut(t)
	if err != nil {
		return err
	}
	tok := "null"
	if next != "" {
		tok = next
	}
	if !isJSON {
		return q.osText(text + "next_token " + tok + "\n")
	}
	if rows == nil {
		rows = []json.RawMessage{}
	}
	var tj any
	if next != "" {
		tj = next
	}
	return q.ok(osObj{{"next_token", tj}, {key, rows}})
}

func (a *esAPI) listIndices(q *esReq) error {
	if _, ok := q.params["help"]; ok {
		return q.osCatHelp(&osCatTable{cols: osIndicesCols})
	}
	p, err := q.osListParams(osListIndicesDefPage, 1, osListIndicesMaxPage, 2)
	if err != nil {
		return err
	}
	if err := osHealthParam(q); err != nil {
		return err
	}
	st, err := a.state(q.ctx)
	if err != nil {
		return err
	}
	all, err := a.osIndexOrder(q, st, p.desc)
	if err != nil {
		return err
	}
	var page []osListIndex
	for _, x := range all {
		if p.token == nil || x.after(p.ctime, p.token[1], p.desc) {
			page = append(page, x)
		}
	}
	next := ""
	if len(page) > p.size {
		page = page[:p.size]
		last := page[len(page)-1]
		next = osListTok(strconv.FormatInt(last.ctime, 10), last.name)
	}
	t, err := a.osIndicesTable(q, page)
	if err != nil {
		return err
	}
	return q.osListOut(t, "indices", next)
}

func (a *esAPI) listShards(q *esReq) error {
	if _, ok := q.params["help"]; ok {
		return q.osCatHelp(&osCatTable{cols: osShardsCols})
	}
	p, err := q.osListParams(osListShardsMinPage, osListShardsMinPage, osListShardsMaxPage, 3)
	if err != nil {
		return err
	}
	st, err := a.state(q.ctx)
	if err != nil {
		return err
	}
	all, err := a.osIndexOrder(q, st, p.desc)
	if err != nil {
		return err
	}
	sh := a.osShardView(q.ctx)
	t := &osCatTable{cols: osShardsCols}
	n, next := 0, ""
	lastShard := -1
	if p.token != nil {
		lastShard, _ = strconv.Atoi(p.token[0])
	}
outer:
	for i, x := range all {
		start := 0
		if p.token != nil {
			if x.ctime == p.ctime && x.name == p.token[2] {
				start = lastShard + 1
			} else if !x.after(p.ctime, p.token[2], p.desc) {
				continue
			}
		}
		for s := start; s < x.m.Shards; s++ {
			rows := sh.shardRows(q, x.name, x.m, s)
			t.rows = append(t.rows, rows...)
			if n += len(rows); n >= p.size {
				if s < x.m.Shards-1 || i < len(all)-1 {
					next = osListTok(strconv.Itoa(s), strconv.FormatInt(x.ctime, 10), x.name)
				}
				break outer
			}
		}
	}
	return q.osListOut(t, "shards", next)
}

func osHealthParam(q *esReq) error {
	switch h := q.param("health"); h {
	case "", "green", "yellow", "red":
		return nil
	default:
		return esErr(400, "illegal_argument_exception", "unknown cluster health status [%s]", h)
	}
}

// osCatIndices is _cat/indices in the OpenSearch dialect: every index of
// the expression, by name.
func (a *esAPI) osCatIndices(q *esReq) error {
	if _, ok := q.params["help"]; ok {
		return q.osCatHelp(&osCatTable{cols: osIndicesCols})
	}
	if err := osHealthParam(q); err != nil {
		return err
	}
	st, err := a.state(q.ctx)
	if err != nil {
		return err
	}
	all, err := a.osIndexOrder(q, st, false)
	if err != nil {
		return err
	}
	sort.Slice(all, func(i, j int) bool { return all[i].name < all[j].name })
	t, err := a.osIndicesTable(q, all)
	if err != nil {
		return err
	}
	return q.osCat(t)
}

// osCatShards is _cat/shards in the OpenSearch dialect.
func (a *esAPI) osCatShards(q *esReq) error {
	t := &osCatTable{cols: osShardsCols}
	if _, ok := q.params["help"]; ok {
		return q.osCatHelp(t)
	}
	st, err := a.state(q.ctx)
	if err != nil {
		return err
	}
	all, err := a.osIndexOrder(q, st, false)
	if err != nil {
		return err
	}
	sort.Slice(all, func(i, j int) bool { return all[i].name < all[j].name })
	sh := a.osShardView(q.ctx)
	for _, x := range all {
		for s := 0; s < x.m.Shards; s++ {
			t.rows = append(t.rows, sh.shardRows(q, x.name, x.m, s)...)
		}
	}
	return q.osCat(t)
}

// ---------------- shard copies ----------------

// osCopy is one copy of a shard as _cat reports it.
type osCopy struct {
	node    string // "" when unassigned
	primary bool
	state   string // STARTED, INITIALIZING, UNASSIGNED
	reason  string // why unassigned
	rs      *ReplicaStatus
}

// osShardView is the placement and the replicas' status, read once.
type osShardView struct {
	v      *view
	live   map[string]bool
	status map[string]*ReplicaStatus // node + "\x00" + shard key
}

func (a *esAPI) osShardView(ctx context.Context) *osShardView {
	v := a.n.curView()
	if fresh, err := loadView(ctx, a.n.cfg.CP); err == nil {
		v = fresh
	}
	sv := &osShardView{v: v, live: map[string]bool{}, status: map[string]*ReplicaStatus{}}
	for _, id := range a.n.Status(ctx).Live {
		sv.live[id] = true
	}
	for _, rs := range a.n.ShardStatus(ctx) {
		sv.status[rs.Node+"\x00"+rs.Shard] = &rs
	}
	return sv
}

// copies lists a shard's copies, the primary first.
func (sv *osShardView) copies(name string, m *IndexMeta, s int) []osCopy {
	k := ShardKey{name, s}
	cs, cfg := sv.v.shardCfg(k)
	if cfg == nil {
		out := []osCopy{{primary: true, state: "UNASSIGNED", reason: "INDEX_CREATED"}}
		for i := 1; i < m.Replicas; i++ {
			out = append(out, osCopy{state: "UNASSIGNED", reason: "INDEX_CREATED"})
		}
		return out
	}
	members := cfg.InSync
	if cs != nil && len(cs.Members) > 0 {
		members = cs.Members
	}
	inSync := map[string]bool{}
	for _, r := range cfg.InSync {
		inSync[r] = true
	}
	var out []osCopy
	add := func(node string, primary bool) {
		c := osCopy{node: node, primary: primary, rs: sv.status[node+"\x00"+k.String()]}
		switch {
		case !sv.live[node]:
			c.node, c.state, c.reason = "", "UNASSIGNED", "NODE_LEFT"
		case inSync[node]:
			c.state = "STARTED"
		default:
			c.state = "INITIALIZING"
		}
		out = append(out, c)
	}
	add(cfg.Primary, true)
	for _, r := range members {
		if r != cfg.Primary {
			add(r, false)
		}
	}
	return out
}

func (c osCopy) docs() int64 {
	if c.rs == nil || c.state != "STARTED" {
		return 0
	}
	return int64(c.rs.Docs)
}

// nodeCells are a copy's ip, id and node (null when unassigned).
func (sv *osShardView) nodeCells(node string) (ip, id, name any) {
	if node == "" {
		return nil, nil, nil
	}
	ni, ok := sv.v.nodes[node]
	if !ok {
		ni = NodeInfo{ID: node}
	}
	h, _ := osHostAddr(ni.HTTP)
	return h, esNodeID(node), node
}

// shardRows are the _cat/shards rows of one shard: OpenSearch's idle
// values (osShardsColsZero) with Brief's own where it has them.
func (sv *osShardView) shardRows(q *esReq, name string, m *IndexMeta, s int) [][]any {
	var out [][]any
	for _, c := range sv.copies(name, m, s) {
		row := make([]any, len(osShardsCols))
		copy(row, osShardsColsZero)
		set := func(col string, v any) { row[osColIdx(osShardsCols, col)] = v }
		pr := "r"
		if c.primary {
			pr = "p"
		}
		ip, id, node := sv.nodeCells(c.node)
		set("index", name)
		set("shard", s)
		set("prirep", pr)
		set("state", c.state)
		set("ip", ip)
		set("id", id)
		set("node", node)
		set("path.data", nil)
		set("path.state", nil)
		if c.state == "UNASSIGNED" {
			for _, col := range []string{"docs", "store", "seq_no.max", "seq_no.local_checkpoint", "seq_no.global_checkpoint", "docs.deleted"} {
				set(col, nil)
			}
			set("unassigned.reason", c.reason)
			at := m.Created
			set("unassigned.at", at.UTC().Format("2006-01-02T15:04:05.000Z"))
			set("unassigned.for", q.osCatTime(time.Since(at).Truncate(time.Millisecond)))
			out = append(out, row)
			continue
		}
		set("docs", int(c.docs()))
		set("store", q.osCatBytes(0))
		if c.state == "INITIALIZING" {
			set("recoverysource.type", "PEER")
		}
		if c.rs != nil {
			set("seq_no.max", strconv.FormatInt(esSeq(c.rs.LCP), 10))
			set("seq_no.local_checkpoint", strconv.FormatInt(esSeq(c.rs.LCP), 10))
			set("seq_no.global_checkpoint", strconv.FormatInt(esSeq(c.rs.GCP), 10))
		}
		out = append(out, row)
	}
	return out
}

func osColIdx(cols []osCatCol, name string) int {
	for i, c := range cols {
		if c.name == name {
			return i
		}
	}
	panic("no column " + name)
}

// ---------------- indices ----------------

// osIndicesTable is the _cat/indices table of idx, in that order:
// OpenSearch's idle values (osIndicesColsZero) with Brief's own where
// it has them.
func (a *esAPI) osIndicesTable(q *esReq, idx []osListIndex) (*osCatTable, error) {
	t := &osCatTable{cols: osIndicesCols}
	if len(idx) == 0 {
		return t, nil
	}
	only := map[string]bool{}
	for _, x := range idx {
		only[x.name] = true
	}
	health, _ := a.healthOf(q.ctx, only)["indices"].(map[string]any)
	sv := a.osShardView(q.ctx)
	want := q.param("health")
	for _, x := range idx {
		color := "red"
		if hi, ok := health[x.name].(map[string]any); ok {
			color = hi["status"].(string)
		}
		if want != "" && want != color {
			continue
		}
		var priDocs int64
		var segs, priSegs int
		for s := 0; s < x.m.Shards; s++ {
			for _, c := range sv.copies(x.name, x.m, s) {
				d := c.docs()
				if d > 0 {
					segs++
				}
				if c.primary {
					priDocs += d
					if d > 0 {
						priSegs++
					}
				}
			}
		}
		row := make([]any, len(osIndicesCols))
		copy(row, osIndicesColsZero)
		set := func(col string, v any) { row[osColIdx(osIndicesCols, col)] = v }
		set("health", color)
		set("status", "open")
		set("index", x.name)
		set("uuid", x.m.UUID)
		set("pri", x.m.Shards)
		set("rep", max(x.m.Replicas-1, 0))
		// docs.count counts the primaries' documents, as OpenSearch does
		set("docs.count", int(priDocs))
		set("creation.date", strconv.FormatInt(x.ctime, 10))
		set("creation.date.string", x.m.Created.UTC().Format("2006-01-02T15:04:05.000Z"))
		for _, col := range []string{"store.size", "pri.store.size"} {
			set(col, q.osCatBytes(0))
		}
		set("segments.count", segs)
		set("pri.segments.count", priSegs)
		t.rows = append(t.rows, row)
	}
	return t, nil
}
