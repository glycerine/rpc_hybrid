package brief

import (
	"fmt"
	"sort"
	"strings"
	"testing"
)

// TestOS_PPLHashOrder pins the column order of `source=<index>` with no
// fields command: the opensearch-sql plugin keeps an index's top-level
// fields in a java.util.HashMap, filled in mapping (alphabetical) order,
// and returns them in its iteration order. The expected orders are what
// OpenSearch 3.10.1 returned for indices with these mappings; 12 keys
// stay in 16 buckets, 13 or more need 32 (and sub-fields do not count).
func TestOS_PPLHashOrder(t *testing.T) {
	keys := func(n int) []string {
		var ks []string
		for i := 0; i < n; i++ {
			ks = append(ks, fmt.Sprintf("f%d", i))
		}
		sort.Strings(ks) // mapping order
		return ks
	}
	for _, c := range []struct {
		keys []string
		want string
	}{
		{keys(12), "f6 f7 f8 f9 f10 f11 f0 f1 f2 f3 f4 f5"},
		{keys(24), "f10 f21 f20 f12 f23 f11 f22 f14 f13 f0 f16 f1 f15 f18 f2 f17 f3 f4 f19 f5 f6 f7 f8 f9"},
		{strings.Fields("a1 b2 c3 d4 e5 f6 g7 h8 ww12 xx11 yy10 zz9"), "a1 b2 c3 d4 e5 f6 g7 h8 ww12 yy10 xx11 zz9"},
		{strings.Fields("bytes city day host hf ip msg name ok rt score small status tiny ts user"),
			"msg small rt city ip score bytes tiny host name ok day user hf status ts"},
		// struct values: insertion (_source) order matters within a bucket
		{strings.Fields("first age"), "first age"},
		{strings.Fields("age first"), "age first"},
		{strings.Fields("srcdest src dest coordinates"), "srcdest src coordinates dest"},
	} {
		in := append([]string{}, c.keys...)
		if got := strings.Join(pplHashOrder(in), " "); got != c.want {
			t.Errorf("pplHashOrder(%v)\n got %s\nwant %s", c.keys, got, c.want)
		}
	}
}

// TestOS_PPLJavaNumbers pins Double.toString / Float.toString, the
// number format of the plugin's responses.
func TestOS_PPLJavaNumbers(t *testing.T) {
	for _, c := range []struct {
		f    float64
		bits int
		want string
	}{
		{2, 64, "2.0"}, {0, 64, "0.0"}, {0.5, 64, "0.5"}, {5e15, 64, "5.0E15"}, {5e-4, 64, "5.0E-4"},
		{1.25e-10, 64, "1.25E-10"}, {1e22, 64, "1.0E22"}, {181648.33333333334, 64, "181648.33333333334"},
		{2.1666666666666665, 32, "2.1666667"}, {1.25e7, 32, "1.25E7"}, {5000000, 32, "5000000.0"},
		{1e7, 64, "1.0E7"}, {9999999, 64, "9999999.0"},
	} {
		if got := pplJavaFloat(c.f, c.bits); got != c.want {
			t.Errorf("pplJavaFloat(%v, %d) = %s, want %s", c.f, c.bits, got, c.want)
		}
	}
}
