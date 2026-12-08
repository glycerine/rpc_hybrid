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

// A new index's bleve analyzer (DefaultNativeMapping) keeps the first
// 255 characters of a longer token, so a base64 blob is not a term
// of its whole length in the index; queries are cut the same way, so
// the token still matches. An index stored naming bleve's "en" keeps
// the analysis it was built with.
func TestDefaultAnalyzerTruncates(t *testing.T) {
	long := strings.Repeat("q", 600)
	terms := func(raw []byte) []int {
		im, err := buildMapping(raw)
		if err != nil {
			t.Fatal(err)
		}
		var out []int
		for _, tk := range im.AnalyzerNamed(im.DefaultAnalyzer).Analyze([]byte("hello " + long + " world")) {
			out = append(out, len([]rune(string(tk.Term))))
		}
		return out
	}
	if got := terms(DefaultNativeMapping()); len(got) != 3 || got[1] != 255 {
		t.Fatalf("default analyzer: term lengths %v, want the long token's 255", got)
	}
	if got := terms([]byte(`{"default_analyzer":"en"}`)); len(got) != 3 || got[1] != 600 {
		t.Fatalf(`"en": term lengths %v, want the long token's 600`, got)
	}
}
