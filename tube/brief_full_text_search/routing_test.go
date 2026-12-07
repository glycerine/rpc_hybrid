package brief

import (
	"fmt"
	"math"
	"strings"
	"testing"
)

// Given a power-of-two shard count, ShardOf always lands in range and is a
// pure function of the routing key.
func TestShardOf_IsStableAndInRange(t *testing.T) {
	for _, n := range []int{1, 2, 4, 8, 64, 1024} {
		for i := 0; i < 1000; i++ {
			k := fmt.Sprintf("doc-%d", i)
			s := ShardOf(k, n)
			if s < 0 || s >= n {
				t.Fatalf("ShardOf(%q,%d)=%d out of range", k, n, s)
			}
			if s2 := ShardOf(k, n); s2 != s {
				t.Fatalf("ShardOf not stable: %d vs %d", s, s2)
			}
		}
	}
}

// When an index splits from n to 2n shards, a doc in shard s moves only to
// child 2s or 2s+1: no doc moves between unrelated shards.
func TestShardOf_SplitSendsDocsToChildren(t *testing.T) {
	for _, n := range []int{1, 2, 8, 32} {
		for i := 0; i < 2000; i++ {
			k := fmt.Sprintf("k%d", i)
			s := ShardOf(k, n)
			c := ShardOf(k, 2*n)
			if c != 2*s && c != 2*s+1 {
				t.Fatalf("key %q: shard %d of %d went to %d of %d", k, s, n, c, 2*n)
			}
		}
	}
}

// Keys spread evenly over shards (chi-squared bound).
func TestShardOf_SpreadsUniformly(t *testing.T) {
	const n, keys = 16, 1 << 16
	counts := make([]int, n)
	for i := 0; i < keys; i++ {
		counts[ShardOf(fmt.Sprintf("user-%d", i), n)]++
	}
	exp := float64(keys) / n
	chi := 0.0
	for _, c := range counts {
		d := float64(c) - exp
		chi += d * d / exp
	}
	// 15 degrees of freedom: p=0.001 critical value is ~37.7.
	if chi > 37.7 {
		t.Fatalf("non-uniform spread, chi2=%.1f counts=%v", chi, counts)
	}
}

// Shard counts must be powers of two; anything else is rejected up front.
func TestValidShardCount(t *testing.T) {
	for _, ok := range []int{1, 2, 4, 1024} {
		if !ValidShardCount(ok) {
			t.Fatalf("%d should be valid", ok)
		}
	}
	for _, bad := range []int{0, -1, 3, 6, 100, 1 << 20} {
		if ValidShardCount(bad) {
			t.Fatalf("%d should be invalid", bad)
		}
	}
}

func TestValidIndexName(t *testing.T) {
	for _, ok := range []string{"a", "logs-2026", "x_1", "0abc", ".kibana_8.0.0_001", ".ds-logs-app-2026.12.06-000001", strings.Repeat("a", 255)} {
		if err := ValidIndexName(ok); err != nil {
			t.Fatalf("%q: %v", ok, err)
		}
	}
	// Elasticsearch's rules (DETAILED_DESIGN §20.3)
	for _, bad := range []string{"", "A", "-x", "_x", "+x", ".", "..", "a/b", "a b", "a*b", "a,b", "a#b", "a:b", "a\x00b", strings.Repeat("a", 256)} {
		if ValidIndexName(bad) == nil {
			t.Fatalf("%q should be invalid", bad)
		}
	}
}

func TestShardKey_StringRoundTrip(t *testing.T) {
	k := ShardKey{Index: "logs", Shard: 7}
	if k.String() != "logs/7" {
		t.Fatalf("got %q", k.String())
	}
	k2, err := ParseShardKey(k.String())
	if err != nil || k2 != k {
		t.Fatalf("round trip: %v %v", k2, err)
	}
	if _, err := ParseShardKey("nope"); err == nil {
		t.Fatal("expected error")
	}
	_ = math.Abs
}
