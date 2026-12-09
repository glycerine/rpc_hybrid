package brief

import (
	"strings"
	"testing"
)

// The standard analyzer splits a token longer than 255 characters (its
// max_token_length) at every 255, as Elasticsearch's does: a base64
// blob or a run of one letter is pieces of 255, not one term of its
// whole length. Characters, not bytes: 300 'é' are 255 and 45.
func TestAnalyzeMaxTokenLength(t *testing.T) {
	a600 := strings.Repeat("a", 600)
	got := analyze("x " + a600 + " y")
	want := []string{"x", strings.Repeat("a", 255), strings.Repeat("a", 255), strings.Repeat("a", 90), "y"}
	if strings.Join(got, "|") != strings.Join(want, "|") {
		t.Fatalf("analyze of a 600-character token: %d tokens of lengths %v, want 5: x, 255, 255, 90, y", len(got), lens(got))
	}
	got = analyze(strings.Repeat("é", 300))
	if len(got) != 2 || len([]rune(got[0])) != 255 || len([]rune(got[1])) != 45 {
		t.Fatalf("300 'é': lengths %v, want 255 and 45 characters", lens(got))
	}
	if got := analyze(strings.Repeat("b", 255)); len(got) != 1 {
		t.Fatalf("255 characters: %d tokens, want 1", len(got))
	}
}

func lens(ts []string) []int {
	var out []int
	for _, s := range ts {
		out = append(out, len([]rune(s)))
	}
	return out
}

