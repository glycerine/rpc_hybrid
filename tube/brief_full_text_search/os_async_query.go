package brief

import (
	"bytes"
	"encoding/json"
	"fmt"
	"strings"
	"unicode/utf8"
)

// The SQL plugin's asynchronous-query routes, /_plugins/_async_query, as
// OpenSearch 3.10.1 answers them with no external data source configured
// (OPENSEARCH_DASH_SPEC §6): async queries run only against external
// sources (S3/Glue, Prometheus, ...), so every well-formed request names
// a data source that does not exist (400 DataSourceNotFoundException), or
// the built-in @opensearch one, which async queries do not support (500);
// every query id is invalid. The SQL plugin's own errors are Gson-printed
// {"status","error":{"type","reason","details"}} as text/plain. This file
// does not register the opensearch-sql component: the SQL engine owns it.

func init() {
	esRouteHooks = append(esRouteHooks, func(a *esAPI) {
		a.route("POST", "/_plugins/_async_query", "", osAsyncQuerySubmit)
		a.route("GET", "/_plugins/_async_query/{queryId}", "", osAsyncQueryByID)
		a.route("DELETE", "/_plugins/_async_query/{queryId}", "", osAsyncQueryByID)
		a.route("POST,PUT,PATCH", "/_plugins/_async_query/{queryId}", "", osMethodNotAllowed("DELETE", "GET"))
		a.route("GET", "/_plugins/_query/_datasources", "", osDatasourcesList)
		a.route("GET", "/_plugins/_query/_datasources/{name}", "", osDatasourceByName)
		a.route("DELETE", "/_plugins/_query/_datasources/{name}", "", osDatasourceByName)
	})
}

// The data source API (/_plugins/_query/_datasources) with none
// configured: the list is empty, a name is not found, and the built-in
// @opensearch may be neither fetched nor deleted. Creating one (an S3,
// Glue or Prometheus connector) is not served.
func osDatasourcesList(q *esReq) error {
	if err := osParamCheck(q); err != nil {
		return err
	}
	q.w.Header().Set("Content-Type", "application/json; charset=UTF-8")
	_, err := q.w.Write([]byte("[]"))
	return err
}

func osDatasourceByName(q *esReq) error {
	if err := osParamCheck(q); err != nil {
		return err
	}
	name := q.vars["name"]
	get := q.r.Method == "GET"
	if name == "@opensearch" {
		verb := "delete"
		if get {
			verb = "fetch"
		}
		return osSQLError(q, 400, "ActionRequestValidationException", "Invalid Request",
			"Validation Failed: 1: Not allowed to "+verb+" datasource with name : @opensearch;")
	}
	details := "Datasource with name: " + name + " doesn't exist"
	if get {
		details = "DataSource with name " + name + " doesn't exist."
	}
	return osSQLError(q, 404, "DataSourceNotFoundException", "There was internal problem at backend", details)
}

// osSQLError writes the SQL plugin's error response.
func osSQLError(q *esReq, status int, typ, reason, details string) error {
	var b bytes.Buffer
	fmt.Fprintf(&b, "{\n  \"status\": %d,\n  \"error\": {\n    \"type\": %s,\n    \"reason\": %s,\n    \"details\": %s\n  }\n}",
		status, osGsonString(typ), osGsonString(reason), osGsonString(details))
	q.w.Header().Set("Content-Type", "text/plain; charset=UTF-8")
	q.w.WriteHeader(status)
	_, err := q.w.Write(b.Bytes())
	return err
}

// osGsonString quotes s as Gson does by default (HTML-safe: < > & = '
// escaped).
func osGsonString(s string) string {
	var b strings.Builder
	b.WriteByte('"')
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
		case '<', '>', '&', '=', '\'', ' ', ' ':
			fmt.Fprintf(&b, `\u%04x`, r)
		default:
			if r < 0x20 {
				fmt.Fprintf(&b, `\u%04x`, r)
			} else {
				b.WriteRune(r)
			}
		}
	}
	b.WriteByte('"')
	return b.String()
}

func osAsyncQueryBadRequest(q *esReq, typ, details string) error {
	return osSQLError(q, 400, typ, "Invalid Request", details)
}

func osAsyncQuerySubmit(q *esReq) error {
	if err := osParamCheck(q); err != nil {
		return err
	}
	if len(bytes.TrimSpace(q.body)) == 0 {
		return osAsyncQueryBadRequest(q, "OpenSearchParseException", "request body is required")
	}
	const pfx = "Error while parsing the request body: "
	f, err := osParseAsyncQuery(q.body)
	if err != nil {
		return osAsyncQueryBadRequest(q, "IllegalArgumentException", pfx+err.Error())
	}
	// CreateAsyncQueryRequest's constructor checks, in this order
	switch {
	case f["query"] == nil:
		return osAsyncQueryBadRequest(q, "IllegalArgumentException", pfx+"Query can't be null")
	case f["datasource"] == nil:
		return osAsyncQueryBadRequest(q, "IllegalArgumentException", pfx+"Datasource can't be null")
	case f["lang"] == nil:
		return osAsyncQueryBadRequest(q, "IllegalArgumentException", pfx+"lang can't be null")
	}
	ds := *f["datasource"]
	if ds == "@opensearch" {
		return osSQLError(q, 500, "UnsupportedOperationException", "There was internal problem at backend",
			"UnSupported datasource type for async queries:: OPENSEARCH")
	}
	return osAsyncQueryBadRequest(q, "DataSourceNotFoundException", "DataSource with name "+ds+" doesn't exist.")
}

// osParseAsyncQuery parses the body as CreateAsyncQueryRequest.fromXContentParser:
// field by field, failing at the first unknown field or language.
func osParseAsyncQuery(body []byte) (map[string]*string, error) {
	dec := json.NewDecoder(bytes.NewReader(body))
	dec.UseNumber()
	tok, err := dec.Token()
	if err != nil {
		return nil, osJacksonErr(body, err)
	}
	if d, ok := tok.(json.Delim); !ok || d != '{' {
		return nil, fmt.Errorf("Failed to parse object: expecting token of type [START_OBJECT] but found [%s]", osAQTokenName(tok))
	}
	f := map[string]*string{}
	for dec.More() {
		kt, err := dec.Token()
		if err != nil {
			return nil, osJacksonErr(body, err)
		}
		name, _ := kt.(string)
		var raw json.RawMessage
		if err := dec.Decode(&raw); err != nil {
			return nil, osJacksonErr(body, err)
		}
		var text *string
		var v any
		d := json.NewDecoder(bytes.NewReader(raw))
		d.UseNumber()
		_ = d.Decode(&v)
		switch x := v.(type) {
		case string:
			text = &x
		case json.Number:
			s := x.String()
			text = &s
		case bool:
			s := fmt.Sprint(x)
			text = &s
		case nil:
		default:
			s := string(raw)
			text = &s
		}
		switch name {
		case "query", "datasource", "sessionId":
			f[name] = text
		case "lang":
			if text == nil {
				f[name] = nil
				break
			}
			l := strings.ToLower(*text)
			if l != "sql" && l != "ppl" {
				return nil, fmt.Errorf("No LangType with text %s found", *text)
			}
			f[name] = &l
		default:
			return nil, fmt.Errorf("Unknown field: %s", name)
		}
	}
	return f, nil
}

func osAQTokenName(tok json.Token) string {
	switch x := tok.(type) {
	case json.Delim:
		switch x {
		case '[':
			return "START_ARRAY"
		case ']':
			return "END_ARRAY"
		case '}':
			return "END_OBJECT"
		}
		return "START_OBJECT"
	case string:
		return "VALUE_STRING"
	case json.Number, float64:
		return "VALUE_NUMBER"
	case bool:
		if x {
			return "VALUE_TRUE"
		}
		return "VALUE_FALSE"
	}
	return "VALUE_NULL"
}

// osJacksonErr words a JSON syntax error as Jackson does where Brief
// knows the wording (an unrecognized bare token); else Go's message.
func osJacksonErr(body []byte, err error) error {
	t := bytes.TrimLeft(body, " \t\r\n")
	if len(t) > 0 {
		r, _ := utf8.DecodeRune(t)
		if r == '_' || r == '$' || ('a' <= r && r <= 'z') || ('A' <= r && r <= 'Z') {
			end := bytes.IndexFunc(t, func(r rune) bool {
				return !(r == '_' || r == '$' || ('a' <= r && r <= 'z') || ('A' <= r && r <= 'Z') || ('0' <= r && r <= '9'))
			})
			if end < 0 {
				end = len(t)
			}
			return fmt.Errorf("Unrecognized token '%s': was expecting (JSON String, Number, Array, Object or token 'null', 'true' or 'false')\n at [Source: REDACTED (`StreamReadFeature.INCLUDE_SOURCE_IN_LOCATION` disabled); byte offset: #%d]",
				t[:end], len(body)-len(t))
		}
	}
	return err
}

func osAsyncQueryByID(q *esReq) error {
	if err := osParamCheck(q); err != nil {
		return err
	}
	return osAsyncQueryBadRequest(q, "AsyncQueryNotFoundException", "Invalid QueryId: "+q.vars["queryId"])
}
