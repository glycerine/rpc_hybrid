package brief

import (
	"math/rand"
	"slices"
	"strings"
	"testing"
	"unicode"
)

// analyzeRunes is analyze as it was written first, over a []rune: the
// reference esTokens must agree with.
func analyzeRunes(s string) []string {
	var out []string
	var cur []rune
	flush := func() {
		if len(cur) > 0 {
			out = append(out, string(cur))
			cur = cur[:0]
		}
	}
	rs := []rune(s)
	letter := func(r rune) bool { return unicode.IsLetter(r) && !ideographic(r) }
	for i, r := range rs {
		switch {
		case ideographic(r):
			flush()
			out = append(out, string(r))
		case unicode.IsLetter(r) || unicode.IsDigit(r) || unicode.Is(unicode.Mn, r) && len(cur) > 0 || r == '_':
			if len(cur) == maxTokenLength {
				flush()
			}
			cur = append(cur, unicode.ToLower(r))
		case len(cur) > 0 && i+1 < len(rs):
			prev, next := cur[len(cur)-1], rs[i+1]
			join := false
			switch {
			case wbMidNumLet(r):
				join = letter(prev) && letter(next) || unicode.IsDigit(prev) && unicode.IsDigit(next)
			case wbMidLetter(r):
				join = letter(prev) && letter(next)
			case wbMidNum(r):
				join = unicode.IsDigit(prev) && unicode.IsDigit(next)
			}
			if join {
				if len(cur) == maxTokenLength {
					flush()
				}
				cur = append(cur, r)
			} else {
				flush()
			}
		default:
			flush()
		}
	}
	flush()
	return out
}

// analyze, over a buffer (esTokens), tokenizes as it did over runes:
// ASCII, letters of many scripts, ideographs, combining marks, the
// mid-word and mid-number punctuation, long runs, invalid UTF-8.
func TestESTokensMatchRunes(t *testing.T) {
	alphabet := []rune("aZ09_ .,'’:;-\t\néİΑωЖאا中文あア가́̈·’‘\U0001F600")
	r := rand.New(rand.NewSource(3))
	check := func(s string) {
		got, want := analyze(s), analyzeRunes(s)
		if !slices.Equal(got, want) {
			t.Fatalf("%q: %q, want %q", s, got, want)
		}
		b, bounds := esTokens([]byte(s), nil, nil)
		var fromBytes []string
		for k := 0; k < len(bounds); k += 2 {
			fromBytes = append(fromBytes, string(b[bounds[k]:bounds[k+1]]))
		}
		if !slices.Equal(fromBytes, want) {
			t.Fatalf("%q as bytes: %q, want %q", s, fromBytes, want)
		}
	}
	for i := 0; i < 20000; i++ {
		var sb strings.Builder
		for n := r.Intn(40); n > 0; n-- {
			sb.WriteRune(alphabet[r.Intn(len(alphabet))])
		}
		s := sb.String()
		if r.Intn(10) == 0 {
			s += "\xff\xfe" + s[:len(s)/2] // invalid UTF-8, cut runes
		}
		check(s)
	}
	check(strings.Repeat("a", 600) + " " + strings.Repeat("Ж", 300) + "'s 1,000.5 don't")
	check("")
}
