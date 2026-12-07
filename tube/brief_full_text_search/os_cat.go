package brief

import (
	"encoding/json"
	"fmt"
	"mime"
	"slices"
	"sort"
	"strings"
)

// The _cat calls OpenSearch-Dashboards makes at boot and the console
// renames (OPENSEARCH_DASH_SPEC §2.3, §2.5, §3.4), plus the GET forms of
// refresh and flush that OpenSearch routes (§1.1).

func init() {
	esRouteHooks = append(esRouteHooks, func(a *esAPI) {
		const catParams = "format h s v help local"
		a.route("GET", "/_cat/plugins", catParams, a.catPlugins)
		a.route("GET", "/_cat/templates", catParams, a.catTemplates)
		a.route("GET", "/_cat/templates/{name}", catParams, a.catTemplates)
		a.route("GET", "/_cat/cluster_manager", catParams+" cluster_manager_timeout", a.catClusterManager)
		a.route("GET", "/_cat/master", catParams+" cluster_manager_timeout", a.catClusterManager)

		// OSD sends GET /{index}/_refresh at the end of every migration.
		// Refresh and flush are no-ops in Brief: every acknowledged
		// write is already visible (DETAILED_DESIGN §20.5).
		a.route("GET", "/{index}/_refresh", resolveParams, a.refresh)
		a.route("GET", "/{index}/_flush", resolveParams+" force wait_if_ongoing", a.refresh)
		a.route("GET,POST", "/_flush", resolveParams+" force wait_if_ongoing", a.refresh)
	})
}

// osCatCol is a _cat column: its name, its aliases, and whether it is
// hidden when h is absent.
type osCatCol struct {
	name    string
	aliases []string
	hidden  bool
	desc    string // for help
	right   bool   // text-align:right: padded on the left in text
}

// osCatTable is a _cat table as OpenSearch's RestTable renders it. A nil
// cell is null in JSON and empty in text; an int cell sorts numerically.
type osCatTable struct {
	cols []osCatCol
	rows [][]any
}

func (t *osCatTable) col(name string) int {
	for i, c := range t.cols {
		if c.name == name {
			return i
		}
		for _, al := range c.aliases {
			if al == name {
				return i
			}
		}
	}
	return -1
}

type osCatShown struct {
	idx     int
	display string
}

// shown is the columns to render, after h [os: RestTable.buildDisplayHeaders]:
// an alias is displayed as asked; an unknown name is dropped.
func (t *osCatTable) shown(h string) []osCatShown {
	var out []osCatShown
	if h == "" {
		for i, c := range t.cols {
			if !c.hidden {
				out = append(out, osCatShown{i, c.name})
			}
		}
		return out
	}
	seen := map[string]bool{}
	for _, p := range strings.Split(h, ",") {
		p = strings.TrimSpace(p)
		if p == "" {
			continue
		}
		if strings.Contains(p, "*") {
			for i, c := range t.cols {
				ok := esGlob(p, c.name)
				for _, al := range c.aliases {
					ok = ok || esGlob(p, al)
				}
				if ok && !seen[c.name] {
					seen[c.name] = true
					out = append(out, osCatShown{i, c.name})
				}
			}
			continue
		}
		if seen[p] {
			continue
		}
		seen[p] = true
		if i := t.col(p); i >= 0 {
			out = append(out, osCatShown{i, p})
		}
	}
	return out
}

// osCatCompare orders cells: null first, ints numerically, the rest as
// strings.
func osCatCompare(a, b any) int {
	switch {
	case a == nil && b == nil:
		return 0
	case a == nil:
		return -1
	case b == nil:
		return 1
	}
	if x, ok := a.(int); ok {
		if y, ok := b.(int); ok {
			switch {
			case x < y:
				return -1
			case x > y:
				return 1
			}
			return 0
		}
	}
	return strings.Compare(fmt.Sprint(a), fmt.Sprint(b))
}

// order applies s [os: RestTable.getRowOrder].
func (t *osCatTable) order(s string) error {
	if s == "" {
		return nil
	}
	type key struct {
		idx int
		rev bool
	}
	var keys []key
	for _, p := range strings.Split(s, ",") {
		rev := false
		if strings.HasSuffix(p, ":desc") {
			p, rev = strings.TrimSuffix(p, ":desc"), true
		} else {
			p = strings.TrimSuffix(p, ":asc")
		}
		i := t.col(p)
		if i < 0 {
			return esErr(500, "unsupported_operation_exception", "Unable to sort by unknown sort key `%s`", p)
		}
		keys = append(keys, key{i, rev})
	}
	sort.SliceStable(t.rows, func(i, j int) bool {
		for _, k := range keys {
			c := osCatCompare(t.rows[i][k.idx], t.rows[j][k.idx])
			if k.rev {
				c = -c
			}
			if c != 0 {
				return c < 0
			}
		}
		return false
	})
	return nil
}

// osCatWantsJSON: format wins, case-insensitively (OSD sends
// format=JSON); without it, an Accept of application/json.
func (q *esReq) osCatWantsJSON() bool {
	if f := q.param("format"); f != "" {
		return strings.EqualFold(f, "json")
	}
	mt, _, err := mime.ParseMediaType(q.r.Header.Get("Accept"))
	return err == nil && mt == "application/json"
}

func osCatRender(v any) (string, bool) {
	if v == nil {
		return "", false
	}
	return fmt.Sprint(v), true
}

// osCat renders t honouring format, h, s and v. JSON values are strings
// or null, keyed by the displayed column name in column order; text pads
// every column but the last.
func (q *esReq) osCat(t *osCatTable) error {
	rows, text, isJSON, err := q.osCatOut(t)
	switch {
	case err != nil:
		return err
	case isJSON:
		return q.ok(rows)
	}
	return q.osText(text)
}

// osCatOut is osCat's rendering: the JSON rows, or else the text.
func (q *esReq) osCatOut(t *osCatTable) (_ []json.RawMessage, _ string, isJSON bool, _ error) {
	if err := t.order(q.param("s")); err != nil {
		return nil, "", false, err
	}
	cols := t.shown(q.param("h"))
	if q.osCatWantsJSON() {
		rows := make([]json.RawMessage, 0, len(t.rows))
		for _, r := range t.rows {
			var sb strings.Builder
			sb.WriteByte('{')
			for i, c := range cols {
				if i > 0 {
					sb.WriteByte(',')
				}
				k, _ := json.Marshal(c.display)
				sb.Write(k)
				sb.WriteByte(':')
				if s, ok := osCatRender(r[c.idx]); ok {
					v, _ := json.Marshal(s)
					sb.Write(v)
				} else {
					sb.WriteString("null")
				}
			}
			sb.WriteByte('}')
			rows = append(rows, json.RawMessage(sb.String()))
		}
		return rows, "", true, nil
	}
	verbose := q.boolParam("v", false)
	width := make([]int, len(cols))
	if verbose {
		for i, c := range cols {
			width[i] = len(c.display)
		}
	}
	for _, r := range t.rows {
		for i, c := range cols {
			s, _ := osCatRender(r[c.idx])
			width[i] = max(width[i], len(s))
		}
	}
	var sb strings.Builder
	line := func(cell func(i int) string) {
		for i := range cols {
			s := cell(i)
			pad := strings.Repeat(" ", width[i]-len(s))
			if t.cols[cols[i].idx].right {
				sb.WriteString(pad + s)
			} else if sb.WriteString(s); i < len(cols)-1 {
				sb.WriteString(pad)
			}
			if i < len(cols)-1 {
				sb.WriteByte(' ')
			}
		}
		sb.WriteByte('\n')
	}
	if verbose {
		line(func(i int) string { return cols[i].display })
	}
	for _, r := range t.rows {
		line(func(i int) string { s, _ := osCatRender(r[cols[i].idx]); return s })
	}
	return nil, sb.String(), false, nil
}

func (q *esReq) osText(s string) error {
	q.w.Header().Set("Content-Type", "text/plain; charset=UTF-8")
	q.w.WriteHeader(200)
	_, err := q.w.Write([]byte(s))
	return err
}

// osCatHelp renders t's help as OpenSearch does: name | aliases | desc,
// each column padded to its widest cell, the last one too.
func (q *esReq) osCatHelp(t *osCatTable) error {
	var wn, wa, wd int
	for _, c := range t.cols {
		wn, wa, wd = max(wn, len(c.name)), max(wa, len(strings.Join(c.aliases, ","))), max(wd, len(c.desc))
	}
	var sb strings.Builder
	for _, c := range t.cols {
		fmt.Fprintf(&sb, "%-*s | %-*s | %-*s\n", wn, c.name, wa, strings.Join(c.aliases, ","), wd, c.desc)
	}
	q.w.Header().Set("Content-Type", "text/plain; charset=UTF-8")
	q.w.WriteHeader(200)
	_, err := q.w.Write([]byte(sb.String()))
	return err
}

// osPlugin is an OpenSearch server plugin whose API Brief serves. Each
// engine registers itself from its own file's init (osRegisterPlugin), so
// _cat/plugins lists it: OSD's plugin UIs check that list to decide
// whether their server side is installed (§2.3, §6).
type osPlugin struct {
	Component   string // e.g. "opensearch-sql"
	Description string
	Enabled     func(a *esAPI) bool // nil: always; else listed only when it reports true
}

var osPlugins []osPlugin

func osRegisterPlugin(p osPlugin) { osPlugins = append(osPlugins, p) }

// catPlugins lists the registered plugins on every live node, as
// OpenSearch does; with none registered the table is empty (§2.3): a fake
// row would only move OSD's failure to /_plugins/...
func (a *esAPI) catPlugins(q *esReq) error {
	t := &osCatTable{cols: []osCatCol{
		{name: "id", hidden: true},
		{name: "name", aliases: []string{"n"}},
		{name: "component", aliases: []string{"c"}},
		{name: "version", aliases: []string{"v"}},
		{name: "description", aliases: []string{"d"}, hidden: true},
	}}
	ps := slices.Clone(osPlugins)
	slices.SortFunc(ps, func(x, y osPlugin) int { return strings.Compare(x.Component, y.Component) })
	for _, ni := range a.liveNodes(q.ctx) {
		for _, p := range ps {
			if p.Enabled != nil && !p.Enabled(a) {
				continue
			}
			t.rows = append(t.rows, []any{esNodeID(ni.ID), ni.ID, p.Component, OSVersion + ".0", p.Description})
		}
	}
	return q.osCat(t)
}

// osCatList renders a list as RestTemplatesAction does: "[a, b]".
func osCatList(v any) string {
	var parts []string
	switch x := v.(type) {
	case string:
		parts = []string{x}
	case []any:
		for _, e := range x {
			parts = append(parts, fmt.Sprint(e))
		}
	}
	return "[" + strings.Join(parts, ", ") + "]"
}

// osCatNum is a template's order, priority or version: an int when it
// is one, so that s sorts it numerically; nil when absent.
func osCatNum(v any) any {
	switch x := v.(type) {
	case nil:
		return nil
	case json.Number:
		if n, err := x.Int64(); err == nil {
			return int(n)
		}
		return x.String()
	case float64:
		return int(x)
	}
	return fmt.Sprint(v)
}

// catTemplates lists the legacy templates, then the composable ones
// [os: RestTemplatesAction]. The name is a single pattern (a comma is
// literal); no match is an empty 200.
func (a *esAPI) catTemplates(q *esReq) error {
	t := &osCatTable{cols: []osCatCol{
		{name: "name", aliases: []string{"n"}},
		{name: "index_patterns", aliases: []string{"t"}},
		{name: "order", aliases: []string{"o", "p"}},
		{name: "version", aliases: []string{"v"}},
		{name: "composed_of", aliases: []string{"c"}},
	}}
	pat := q.vars["name"]
	for _, kind := range []string{"template/", "index_template/"} {
		all, err := a.esList(q.ctx, kind)
		if err != nil {
			return err
		}
		for _, n := range sortedKeysS(all) {
			if pat != "" && !esGlob(pat, n) {
				continue
			}
			var body map[string]any
			decodeJSONNumber(all[n], &body)
			if kind == "template/" {
				order := osCatNum(body["order"])
				if order == nil {
					order = 0
				}
				t.rows = append(t.rows, []any{n, osCatList(body["index_patterns"]), order, osCatNum(body["version"]), ""})
				continue
			}
			prio := osCatNum(body["priority"])
			if prio == nil {
				prio = 0
			}
			t.rows = append(t.rows, []any{n, osCatList(body["index_patterns"]), prio, osCatNum(body["version"]), osCatList(body["composed_of"])})
		}
	}
	return q.osCat(t)
}

// catClusterManager names the node that serves cluster metadata: the
// answering node, as GET /_cluster/state's master_node does.
func (a *esAPI) catClusterManager(q *esReq) error {
	me := a.n.cfg.Info
	for _, ni := range a.liveNodes(q.ctx) {
		if ni.ID == me.ID {
			me = ni
		}
	}
	ip, _ := hostIP(me.HTTP)
	return q.osCat(&osCatTable{
		cols: []osCatCol{
			{name: "id"},
			{name: "host", aliases: []string{"h"}},
			{name: "ip"},
			{name: "node", aliases: []string{"n"}},
		},
		rows: [][]any{{esNodeID(me.ID), ip, ip, me.ID}},
	})
}
