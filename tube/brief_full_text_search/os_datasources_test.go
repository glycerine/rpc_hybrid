package brief

import (
	"strings"
	"testing"
)

// The SQL plugin's data source API, as OpenSearch 3.10.1 answers it with
// no data source configured: OSD's /api/dataconnections (observability,
// query workbench) lists them on every page of the full image.
func TestOS_QueryDatasources(t *testing.T) {
	e := newES(t)
	e.os = true
	for _, c := range []struct {
		method, path string
		status       int
		want         string
	}{
		{"GET", "/_plugins/_query/_datasources", 200, `[]`},
		{"GET", "/_plugins/_query/_datasources/nope", 404, "{\n  \"status\": 404,\n  \"error\": {\n    \"type\": \"DataSourceNotFoundException\",\n    \"reason\": \"There was internal problem at backend\",\n    \"details\": \"DataSource with name nope doesn\\u0027t exist.\"\n  }\n}"},
		{"GET", "/_plugins/_query/_datasources/@opensearch", 400, "{\n  \"status\": 400,\n  \"error\": {\n    \"type\": \"ActionRequestValidationException\",\n    \"reason\": \"Invalid Request\",\n    \"details\": \"Validation Failed: 1: Not allowed to fetch datasource with name : @opensearch;\"\n  }\n}"},
		{"DELETE", "/_plugins/_query/_datasources/nope", 404, "{\n  \"status\": 404,\n  \"error\": {\n    \"type\": \"DataSourceNotFoundException\",\n    \"reason\": \"There was internal problem at backend\",\n    \"details\": \"Datasource with name: nope doesn\\u0027t exist\"\n  }\n}"},
		{"DELETE", "/_plugins/_query/_datasources/@opensearch", 400, "{\n  \"status\": 400,\n  \"error\": {\n    \"type\": \"ActionRequestValidationException\",\n    \"reason\": \"Invalid Request\",\n    \"details\": \"Validation Failed: 1: Not allowed to delete datasource with name : @opensearch;\"\n  }\n}"},
	} {
		r := e.do(c.method, c.path, "")
		if r.status != c.status || strings.TrimSpace(string(r.raw)) != c.want {
			t.Errorf("%s %s: %d %s\nwant %d %s", c.method, c.path, r.status, r.raw, c.status, c.want)
		}
	}
}
