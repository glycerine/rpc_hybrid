package brief

import (
	"strings"
	"testing"
)

// _cat/aliases/{name} (OSD's backend_compatibility plugin asks
// /_cat/aliases/<pattern>?format=json&h=alias,index) and _remote/info
// (query_enhancements' data source routes), as OpenSearch 3.10.1 answers.
func TestOS_CatAliasesNameAndRemoteInfo(t *testing.T) {
	e := newES(t)
	e.os = true
	e.must(200, "PUT", "/i1", `{"aliases":{"a1":{},"b1":{}}}`)
	e.must(200, "PUT", "/i2", `{"aliases":{"a1":{}}}`)
	for path, want := range map[string]string{
		"/_cat/aliases/a*?format=json&h=alias,index": `[{"alias":"a1","index":"i1"},{"alias":"a1","index":"i2"}]`,
		"/_cat/aliases/b1,zz*?format=json&h=alias":   `[{"alias":"b1"}]`,
		"/_cat/aliases/nomatch*?format=json":         `[]`,
		"/_cat/aliases/nomatch?format=json":          `[]`,
		"/_cat/aliases?format=json&h=alias,index":    `[{"alias":"a1","index":"i1"},{"alias":"a1","index":"i2"},{"alias":"b1","index":"i1"}]`,
		"/_remote/info": `{}`,
	} {
		r := e.do("GET", path, "")
		if r.status != 200 || strings.TrimSpace(string(r.raw)) != want {
			t.Errorf("%s: %d %s, want %s", path, r.status, r.raw, want)
		}
	}
}
