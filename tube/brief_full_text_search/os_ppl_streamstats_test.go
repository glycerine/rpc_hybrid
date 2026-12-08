package brief

import (
	"fmt"
	"testing"
)

// TestOS_PPLStreamstatsResetGlobal pins streamstats' reset_before,
// reset_after and global options as the opensearch-sql documentation
// describes them (OpenSearch 3.10.1 itself answers them with a 500, so
// there is no golden): reset_before=(e) clears every group's statistics
// before a row where e holds, reset_after=(e) after it; with a window,
// global=true (the default) takes the window from all rows and then
// the row's group within it, global=false a window per group.
func TestOS_PPLStreamstatsResetGlobal(t *testing.T) {
	hosts := []string{"a", "b", "a", "b", "a", "a"}
	for _, c := range []struct {
		q    string
		want string
	}{
		{"streamstats sum(bytes) as s", "[1 3 6 10 15 21]"},
		{"streamstats reset_before=(bytes=3) sum(bytes) as s", "[1 3 3 7 12 18]"},
		{"streamstats reset_after=(bytes=3) sum(bytes) as s", "[1 3 6 4 9 15]"},
		{"streamstats reset_after=bytes>=3 count() as s", "[1 2 3 1 1 1]"},
		{"streamstats reset_before=(bytes=4) sum(bytes) as s by host", "[1 2 4 4 5 11]"}, // a restarts at row 5 too
		{"streamstats window=2 sum(bytes) as s by host", "[1 2 3 4 5 11]"},
		{"streamstats window=2 global=true sum(bytes) as s by host", "[1 2 3 4 5 11]"},
		{"streamstats window=2 global=false sum(bytes) as s by host", "[1 2 4 6 8 11]"},
		{"streamstats current=false window=2 global=true sum(bytes) as s by host", "[<nil> <nil> 1 2 3 5]"},
	} {
		cmds, err := pplParse("source=x | " + c.q)
		if err != nil {
			t.Fatalf("%s: %v", c.q, err)
		}
		tb := &pplTable{pplSchema: pplSchema{src: c.q, cols: []pplCol{{name: "host", typ: "string"}, {name: "bytes", typ: "bigint"}}}}
		for i, h := range hosts {
			tb.rows = append(tb.rows, []any{h, int64(i + 1)})
		}
		for _, cmd := range cmds[1:] {
			if err := tb.apply(cmd); err != nil {
				t.Fatalf("%s: %v", c.q, err)
			}
		}
		var got []any
		for _, r := range tb.rows {
			got = append(got, r[len(r)-1])
		}
		if g := fmt.Sprint(got); g != c.want {
			t.Errorf("%s\n got %s\nwant %s", c.q, g, c.want)
		}
	}
}
