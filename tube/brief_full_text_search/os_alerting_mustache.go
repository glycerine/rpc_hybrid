package brief

import (
	"bytes"
	"encoding/json"
	"fmt"
	"sort"
	"strconv"
	"strings"
)

// Mustache templates for alerting's action messages and subjects, and the
// values they render: OpenSearch's lang-mustache (mustache.java with the
// plugin's reflection handler) renders a monitor run's ctx, which is made
// of Java maps and lists.
//
//   - {{x}} escapes the value as a JSON string body (the script's default
//     content type is JSON): " becomes \", \ becomes \\, controls \n ...;
//     {{{x}}} and {{& x}} do not escape.
//   - {{#x}}..{{/x}} renders once per list element, once with a map or a
//     true value pushed, and not at all for false, null, "" or [];
//     {{^x}}..{{/x}} is its inverse. {{! comment}}.
//   - Dotted names (ctx.results.0.hits) walk maps, and lists by index.
//   - A map renders as Java's AbstractMap.toString, {k=v, k2=v2}, in its
//     iteration order; a list as [a, b] inside a map, and as {0=a, 1=b}
//     when it is the rendered value itself (the handler wraps a list it
//     returns into a map keyed by index); numbers keep their JSON text, so
//     a double reads 7.0 as in Java.
//
// jmap is an ordered map: ctx maps keep the plugin's insertion order, and
// search results keep java.util.HashMap's order (alertHashOrder), which is
// also the order the _execute response shows them in.

type jmap struct {
	keys []string
	m    map[string]any
}

func newJmap() *jmap { return &jmap{m: map[string]any{}} }

func (j *jmap) set(k string, v any) *jmap {
	if _, ok := j.m[k]; !ok {
		j.keys = append(j.keys, k)
	}
	j.m[k] = v
	return j
}

func (j *jmap) get(k string) (any, bool) {
	if j == nil {
		return nil, false
	}
	v, ok := j.m[k]
	return v, ok
}

func (j *jmap) MarshalJSON() ([]byte, error) {
	var b bytes.Buffer
	b.WriteByte('{')
	for i, k := range j.keys {
		if i > 0 {
			b.WriteByte(',')
		}
		kb, _ := json.Marshal(k)
		b.Write(kb)
		b.WriteByte(':')
		enc := json.NewEncoder(&b)
		enc.SetEscapeHTML(false)
		if err := enc.Encode(j.m[k]); err != nil {
			return nil, err
		}
		b.Truncate(b.Len() - 1)
	}
	b.WriteByte('}')
	return b.Bytes(), nil
}

// jmapOf builds an ordered map from pairs.
func jmapOf(kv ...any) *jmap {
	j := newJmap()
	for i := 0; i+1 < len(kv); i += 2 {
		j.set(kv[i].(string), kv[i+1])
	}
	return j
}

// alertHashOrder is the iteration order of a java.util.HashMap that had
// keys put in the given order (default capacity, load factor 0.75; buckets
// keep insertion order, resizes split them stably).
func alertHashOrder(keys []string) []string {
	capa := 16
	for float64(len(keys)) > float64(capa)*0.75 {
		capa *= 2
	}
	idx := func(k string) int {
		h := uint32(javaStringHash(k))
		h ^= h >> 16
		return int(h & uint32(capa-1))
	}
	out := append([]string(nil), keys...)
	pos := map[string]int{}
	for i, k := range keys {
		pos[k] = i
	}
	sort.SliceStable(out, func(a, b int) bool {
		ia, ib := idx(out[a]), idx(out[b])
		if ia != ib {
			return ia < ib
		}
		return pos[out[a]] < pos[out[b]]
	})
	return out
}

// javaHashed converts a decoded JSON value into jmaps in HashMap order
// (as XContentHelper.convertToMap(unordered) leaves a search response).
// keyOrder is the keys' put order where known (the JSON order is lost by
// map[string]any; sorted order stands in, which matters only for keys
// that share a bucket).
func javaHashed(v any) any {
	switch x := v.(type) {
	case map[string]any:
		keys := make([]string, 0, len(x))
		for k := range x {
			keys = append(keys, k)
		}
		sort.Strings(keys)
		j := newJmap()
		for _, k := range alertHashOrder(keys) {
			j.set(k, javaHashed(x[k]))
		}
		return j
	case *jmap:
		j := newJmap()
		for _, k := range alertHashOrder(x.keys) {
			j.set(k, javaHashed(x.m[k]))
		}
		return j
	case []any:
		out := make([]any, len(x))
		for i, e := range x {
			out[i] = javaHashed(e)
		}
		return out
	}
	return v
}

// toPlain turns jmaps back into map[string]any (for scripts and storage).
func toPlain(v any) any {
	switch x := v.(type) {
	case *jmap:
		m := make(map[string]any, len(x.keys))
		for _, k := range x.keys {
			m[k] = toPlain(x.m[k])
		}
		return m
	case map[string]any:
		m := make(map[string]any, len(x))
		for k, e := range x {
			m[k] = toPlain(e)
		}
		return m
	case []any:
		out := make([]any, len(x))
		for i, e := range x {
			out[i] = toPlain(e)
		}
		return out
	case []string:
		out := make([]any, len(x))
		for i, e := range x {
			out[i] = e
		}
		return out
	}
	return v
}

// javaString renders a value as Java's toString of the plugin's objects.
func javaString(v any, top bool) string {
	switch x := v.(type) {
	case nil:
		return "null"
	case string:
		return x
	case json.Number:
		return string(x)
	case bool:
		return strconv.FormatBool(x)
	case int:
		return strconv.Itoa(x)
	case int64:
		return strconv.FormatInt(x, 10)
	case float64:
		return javaDouble(x)
	case *jmap:
		var b strings.Builder
		b.WriteByte('{')
		for i, k := range x.keys {
			if i > 0 {
				b.WriteString(", ")
			}
			b.WriteString(k)
			b.WriteByte('=')
			b.WriteString(javaString(x.m[k], false))
		}
		b.WriteByte('}')
		return b.String()
	case map[string]any:
		return javaString(javaHashed(x), top)
	case []string:
		return javaString(toPlain(x), top)
	case []any:
		var b strings.Builder
		if top {
			b.WriteByte('{')
			for i, e := range x {
				if i > 0 {
					b.WriteString(", ")
				}
				b.WriteString(strconv.Itoa(i))
				b.WriteByte('=')
				b.WriteString(javaString(e, false))
			}
			b.WriteByte('}')
			return b.String()
		}
		b.WriteByte('[')
		for i, e := range x {
			if i > 0 {
				b.WriteString(", ")
			}
			b.WriteString(javaString(e, false))
		}
		b.WriteByte(']')
		return b.String()
	}
	return fmt.Sprint(v)
}

// ---------------- the template engine ----------------

type mustacheNode struct {
	kind     byte // 't' text, 'v' escaped var, 'r' raw var, '#' section, '^' inverted
	text     string
	children []*mustacheNode
}

func compileMustache(src string) ([]*mustacheNode, error) {
	nodes, rest, closed, err := mustacheParse(src, "")
	if err != nil {
		return nil, err
	}
	if closed != "" || rest != "" {
		return nil, fmt.Errorf("unexpected close tag [%s]", closed)
	}
	return nodes, nil
}

// mustacheParse parses until {{/name}} (when name is set) or the end.
func mustacheParse(src, name string) (nodes []*mustacheNode, rest string, closed string, err error) {
	for len(src) > 0 {
		i := strings.Index(src, "{{")
		if i < 0 {
			nodes = append(nodes, &mustacheNode{kind: 't', text: src})
			return nodes, "", "", nilIfOpen(name)
		}
		if i > 0 {
			nodes = append(nodes, &mustacheNode{kind: 't', text: src[:i]})
		}
		src = src[i+2:]
		if strings.HasPrefix(src, "{") {
			j := strings.Index(src, "}}}")
			if j < 0 {
				return nil, "", "", fmt.Errorf("Improperly closed variable")
			}
			nodes = append(nodes, &mustacheNode{kind: 'r', text: strings.TrimSpace(src[1:j])})
			src = src[j+3:]
			continue
		}
		j := strings.Index(src, "}}")
		if j < 0 {
			return nil, "", "", fmt.Errorf("Improperly closed variable")
		}
		tag := strings.TrimSpace(src[:j])
		src = src[j+2:]
		if tag == "" {
			continue
		}
		switch tag[0] {
		case '!':
		case '&':
			nodes = append(nodes, &mustacheNode{kind: 'r', text: strings.TrimSpace(tag[1:])})
		case '#', '^':
			n := strings.TrimSpace(tag[1:])
			kids, r, c, err := mustacheParse(src, n)
			if err != nil {
				return nil, "", "", err
			}
			if c != n {
				return nil, "", "", fmt.Errorf("Failed to close '%s' tag", n)
			}
			nodes = append(nodes, &mustacheNode{kind: tag[0], text: n, children: kids})
			src = r
		case '/':
			return nodes, src, strings.TrimSpace(tag[1:]), nil
		case '>', '=':
			return nil, "", "", fmt.Errorf("unsupported mustache tag [%s]", tag)
		default:
			nodes = append(nodes, &mustacheNode{kind: 'v', text: tag})
		}
	}
	return nodes, "", "", nilIfOpen(name)
}

func nilIfOpen(name string) error {
	if name != "" {
		return fmt.Errorf("Failed to close '%s' tag", name)
	}
	return nil
}

// renderMustache renders src over the context value.
func renderMustache(src string, ctx any) (string, error) {
	nodes, err := compileMustache(src)
	if err != nil {
		return "", err
	}
	var b strings.Builder
	mustacheRender(&b, nodes, []any{ctx})
	return b.String(), nil
}

func mustacheRender(b *strings.Builder, nodes []*mustacheNode, stack []any) {
	for _, n := range nodes {
		switch n.kind {
		case 't':
			b.WriteString(n.text)
		case 'v', 'r':
			v, ok := mustacheLookup(stack, n.text)
			if !ok || v == nil {
				continue
			}
			s := javaString(v, true)
			if n.kind == 'v' {
				s = jsonEscapeBody(s)
			}
			b.WriteString(s)
		case '#':
			v, _ := mustacheLookup(stack, n.text)
			switch x := v.(type) {
			case []any:
				for _, e := range x {
					mustacheRender(b, n.children, append(stack, e))
				}
			case []string:
				for _, e := range x {
					mustacheRender(b, n.children, append(stack, e))
				}
			default:
				if mustacheTruthy(v) {
					mustacheRender(b, n.children, append(stack, v))
				}
			}
		case '^':
			v, _ := mustacheLookup(stack, n.text)
			if !mustacheTruthy(v) {
				mustacheRender(b, n.children, stack)
			}
		}
	}
}

func mustacheTruthy(v any) bool {
	switch x := v.(type) {
	case nil:
		return false
	case bool:
		return x
	case string:
		return x != ""
	case []any:
		return len(x) > 0
	case []string:
		return len(x) > 0
	}
	return true
}

func mustacheMember(v any, k string) (any, bool) {
	switch x := v.(type) {
	case *jmap:
		return x.get(k)
	case map[string]any:
		e, ok := x[k]
		return e, ok
	case []any:
		if i, err := strconv.Atoi(k); err == nil && i >= 0 && i < len(x) {
			return x[i], true
		}
	case []string:
		if i, err := strconv.Atoi(k); err == nil && i >= 0 && i < len(x) {
			return x[i], true
		}
	}
	return nil, false
}

func mustacheLookup(stack []any, name string) (any, bool) {
	if name == "." {
		return stack[len(stack)-1], true
	}
	parts := strings.Split(name, ".")
	for i := len(stack) - 1; i >= 0; i-- {
		v, ok := mustacheMember(stack[i], parts[0])
		if !ok {
			continue
		}
		for _, p := range parts[1:] {
			v, ok = mustacheMember(v, p)
			if !ok {
				return nil, false
			}
		}
		return v, true
	}
	return nil, false
}

// jsonEscapeBody escapes s as the inside of a JSON string, as Jackson's
// quoteAsString does.
func jsonEscapeBody(s string) string {
	var b strings.Builder
	for _, r := range s {
		switch r {
		case '"':
			b.WriteString(`\"`)
		case '\\':
			b.WriteString(`\\`)
		case '\n':
			b.WriteString(`\n`)
		case '\r':
			b.WriteString(`\r`)
		case '\t':
			b.WriteString(`\t`)
		case '\b':
			b.WriteString(`\b`)
		case '\f':
			b.WriteString(`\f`)
		default:
			if r < 0x20 {
				fmt.Fprintf(&b, `\u%04X`, r)
			} else {
				b.WriteRune(r)
			}
		}
	}
	return b.String()
}
