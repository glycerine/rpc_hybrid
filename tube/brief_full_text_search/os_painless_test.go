package brief

import (
	"encoding/json"
	"strings"
	"testing"
)

// OSD core's three server-side scripts, verbatim with the indentation
// they have inside their template literals [osd:
// src/core/server/saved_objects/service/lib/repository.ts:695-704,
// 744-753, 1626-1634]. OPENSEARCH_DASH_SPEC §5.
const osdDeleteByNamespaceScript = `
              if (!ctx._source.containsKey('namespaces')) {
                ctx.op = "delete";
              } else {
                ctx._source['namespaces'].removeAll(Collections.singleton(params['namespace']));
                if (ctx._source['namespaces'].empty) {
                  ctx.op = "delete";
                }
              }
            `

const osdDeleteByWorkspaceScript = `
              if (!ctx._source.containsKey('workspaces')) {
                ctx.op = "delete";
              } else {
                ctx._source['workspaces'].removeAll(Collections.singleton(params['workspace']));
                if (ctx._source['workspaces'].empty) {
                  ctx.op = "delete";
                }
              }
            `

const osdIncrementCounterScript = `
              if (ctx._source[params.type][params.counterFieldName] == null) {
                ctx._source[params.type][params.counterFieldName] = params.count;
              }
              else {
                ctx._source[params.type][params.counterFieldName] += params.count;
              }
              ctx._source.updated_at = params.time;
            `

// osScript is a script object as OSD sends it.
func osScript(src string, params map[string]any) map[string]any {
	m := map[string]any{"source": src, "lang": "painless"}
	if params != nil {
		m["params"] = params
	}
	return m
}

// Each OSD script, through the registry (tier 1) and through the
// interpreter (tier 2): the same new source and ctx.op, on the cases OSD
// produces.
func TestPainless_OSDScriptsBothTiers(t *testing.T) {
	type tc struct {
		name, script string
		params       string
		src          string
		wantSrc      string // "" when the op is delete
		wantOp       string
	}
	cases := []tc{
		{"ns: no namespaces", osdDeleteByNamespaceScript, `{"namespace":"s1"}`, `{"type":"x","namespace":"s1"}`, "", "delete"},
		{"ns: last one", osdDeleteByNamespaceScript, `{"namespace":"s1"}`, `{"type":"x","namespaces":["s1"]}`, "", "delete"},
		{"ns: one of two", osdDeleteByNamespaceScript, `{"namespace":"s1"}`, `{"type":"x","namespaces":["s1","s2"]}`, `{"type":"x","namespaces":["s2"]}`, "index"},
		{"ns: absent", osdDeleteByNamespaceScript, `{"namespace":"s1"}`, `{"type":"x","namespaces":["s2"]}`, `{"type":"x","namespaces":["s2"]}`, "index"},
		{"ns: duplicates", osdDeleteByNamespaceScript, `{"namespace":"s1"}`, `{"namespaces":["s1","s2","s1"]}`, `{"namespaces":["s2"]}`, "index"},
		{"ws: no workspaces", osdDeleteByWorkspaceScript, `{"workspace":"w1"}`, `{"type":"x"}`, "", "delete"},
		{"ws: last one", osdDeleteByWorkspaceScript, `{"workspace":"w1"}`, `{"workspaces":["w1"]}`, "", "delete"},
		{"ws: one of two", osdDeleteByWorkspaceScript, `{"workspace":"w1"}`, `{"workspaces":["w2","w1"],"namespaces":["w1"]}`, `{"workspaces":["w2"],"namespaces":["w1"]}`, "index"},
		{"counter: missing field", osdIncrementCounterScript, `{"count":1,"time":"T1","type":"cnt","counterFieldName":"hits"}`,
			`{"type":"cnt","cnt":{"title":"t"},"updated_at":"T0"}`, `{"type":"cnt","cnt":{"title":"t","hits":1},"updated_at":"T1"}`, "index"},
		{"counter: existing field", osdIncrementCounterScript, `{"count":2,"time":"T2","type":"cnt","counterFieldName":"hits"}`,
			`{"type":"cnt","cnt":{"title":"t","hits":1},"updated_at":"T1"}`, `{"type":"cnt","cnt":{"title":"t","hits":3},"updated_at":"T2"}`, "index"},
		{"counter: null field", osdIncrementCounterScript, `{"count":4,"time":"T2","type":"cnt","counterFieldName":"hits"}`,
			`{"cnt":{"hits":null}}`, `{"cnt":{"hits":4},"updated_at":"T2"}`, "index"},
	}
	for _, c := range cases {
		var params map[string]any
		if err := decodeJSONNumber([]byte(c.params), &params); err != nil {
			t.Fatal(err)
		}
		s, e := parseScript(osScript(c.script, params))
		if e != nil {
			t.Fatal(e)
		}
		run := map[string]func(src map[string]any) (map[string]any, string, bool, *esError){
			"registry": func(src map[string]any) (map[string]any, string, bool, *esError) {
				return registryUpdateScript(s, src, "index")
			},
			"interpreter": func(src map[string]any) (map[string]any, string, bool, *esError) {
				return painlessUpdateScript(s, src, "index")
			},
		}
		for tier, f := range run {
			var src map[string]any
			if err := decodeJSONNumber([]byte(c.src), &src); err != nil {
				t.Fatal(err)
			}
			out, op, ok, e := f(src)
			if !ok || e != nil {
				t.Fatalf("%s [%s]: ok=%v err=%v", c.name, tier, ok, e)
			}
			if op != c.wantOp {
				t.Fatalf("%s [%s]: op %q, want %q", c.name, tier, op, c.wantOp)
			}
			if c.wantSrc != "" {
				if got, want := js(mustJSON(js(out))), js(mustJSON(c.wantSrc)); got != want {
					t.Fatalf("%s [%s]: source %s, want %s", c.name, tier, got, want)
				}
			}
		}
	}
}

// The registry keys on normalized source: OSD's indentation inside a
// template literal, blank lines or none, all hit the same entry.
func TestPainless_OSDRegistryIgnoresIndentation(t *testing.T) {
	for _, src := range []string{osdDeleteByNamespaceScript, osdDeleteByWorkspaceScript, osdIncrementCounterScript} {
		for _, v := range []string{src, strings.TrimSpace(src), "\n\n" + strings.ReplaceAll(src, "\n", "\n\n\t  ") + "\n"} {
			s, _ := parseScript(osScript(v, map[string]any{"namespace": "a", "workspace": "a", "type": "t", "counterFieldName": "c", "count": 1.0, "time": "x"}))
			src := map[string]any{"t": map[string]any{}, "namespaces": []any{"a", "b"}, "workspaces": []any{"a", "b"}}
			if _, _, ok, e := registryUpdateScript(s, src, "index"); !ok || e != nil {
				t.Fatalf("registry missed %q: %v", v, e)
			}
		}
	}
}

// The interpreter's update context: ctx._source read and write by .f and
// ['f'], ctx.op, params, == null, +=, containsKey, removeAll,
// Collections.singleton, .empty, and runtime errors.
func TestPainless_UpdateContext(t *testing.T) {
	for _, c := range []struct {
		script, src, want, op string
	}{
		{`ctx._source.a = params.x`, `{}`, `{"a":7}`, "index"},
		{`ctx._source['a'] = params['x']; ctx._source.b.c = 'v';`, `{"b":{}}`, `{"a":7,"b":{"c":"v"}}`, "index"},
		{`ctx._source.n += params.x; ctx._source.n += 1`, `{"n":1}`, `{"n":9}`, "index"},
		{`ctx._source.n -= 1`, `{"n":1}`, `{"n":0}`, "index"},
		{`if (ctx._source.z == null) { ctx._source.z = 'set' }`, `{}`, `{"z":"set"}`, "index"},
		{`ctx.op = 'noop'`, `{"a":1}`, `{"a":1}`, "noop"},
		{`if (ctx._source.l.contains('x')) { ctx.op = "delete" }`, `{"l":["x"]}`, ``, "delete"},
		{`ctx._source.l.removeAll(Collections.singleton('x')); if (ctx._source.l.empty) { ctx.op = "delete" }`, `{"l":["x","x"]}`, ``, "delete"},
		{`ctx._source.l.removeAll(Collections.singleton('x')); if (!ctx._source.l.empty) { ctx._source.k = ctx._source.l.size() }`, `{"l":["x","y"]}`, `{"l":["y"],"k":1}`, "index"},
		{`ctx._source.l.add('z')`, `{"l":[]}`, `{"l":["z"]}`, "index"},
		{`ctx._source.remove('a')`, `{"a":1,"b":2}`, `{"b":2}`, "index"},
		{`ctx._source.s = ctx._source.containsKey('a') && !ctx._source.containsKey('q')`, `{"a":1}`, `{"a":1,"s":true}`, "index"},
		{`def l = ctx._source.l; for (x in l) { ctx._source[x] = 1 }`, `{"l":["p","q"]}`, `{"l":["p","q"],"p":1,"q":1}`, "index"},
		{`if (ctx.op == 'create') { ctx._source.c = true }`, `{}`, `{}`, "index"},
	} {
		var src map[string]any
		decodeJSONNumber([]byte(c.src), &src)
		s, _ := parseScript(osScript(c.script, map[string]any{"x": json.Number("7")}))
		out, op, ok, e := painlessUpdateScript(s, src, "index")
		if !ok || e != nil {
			t.Fatalf("%q: ok=%v %v", c.script, ok, e)
		}
		if op != c.op {
			t.Fatalf("%q: op %q want %q", c.script, op, c.op)
		}
		if c.want != "" {
			if got, want := js(mustJSON(js(out))), js(mustJSON(c.want)); got != want {
				t.Fatalf("%q: got %s want %s", c.script, got, want)
			}
		}
	}
	// runtime errors: a null dereference is the 400 OpenSearch returns
	for _, bad := range []string{`ctx._source.a = params.missing.b`, `ctx._source.nope.b += 1`} {
		s, _ := parseScript(osScript(bad, nil))
		_, _, ok, e := painlessUpdateScript(s, map[string]any{}, "index")
		if !ok || e == nil || e.Status != 400 || e.Type != "illegal_argument_exception" || e.Reason != "failed to execute script" ||
			e.Cause == nil || e.Cause.Type != "script_exception" || e.Cause.Reason != "runtime error" {
			t.Fatalf("%q: %v %+v", bad, ok, e)
		}
	}
	// arithmetic: + - * / % with precedence; / and % of whole numbers
	// truncate as long arithmetic; + with a string concatenates
	{
		s, _ := parseScript(osScript(`ctx._source.a = params.x * 2 + 1; ctx._source.b = 7 / 2; ctx._source.c = params.x / 2.5; ctx._source.d = 'n' + params.x; ctx._source.e = -params.x % 2`, map[string]any{"x": 3}))
		out, _, ok, e := painlessUpdateScript(s, map[string]any{}, "index")
		got, _ := json.Marshal(out)
		if !ok || e != nil || string(got) != `{"a":7,"b":3,"c":1.2,"d":"n3","e":-1}` {
			t.Fatalf("arithmetic: %v %v %s", ok, e, got)
		}
	}
	// outside the subset: not handled (the caller reports a compile error)
	s, _ := parseScript(osScript(`ctx._source.a = params.x ^ 2`, nil))
	if _, _, ok, _ := painlessUpdateScript(s, map[string]any{}, "index"); ok {
		t.Fatal("xor parsed")
	}
}

func mustJSON(s string) any {
	var v any
	if err := json.Unmarshal([]byte(s), &v); err != nil {
		panic(err)
	}
	return v
}
