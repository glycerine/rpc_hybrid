package brief

import (
	"math/rand/v2"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"unicode"
	"unicode/utf8"
)

// esTokensRef is esTokens as it was before its ASCII fast path, the
// reference the fast path is checked against. esTokens is analyze's tokenizer: it appends each token of s
// (lowercased, UTF-8) to buf, and its start and end in buf to bounds.
func esTokensRef[T string | []byte](s T, buf []byte, bounds []int32) ([]byte, []int32) {
	start, runes := len(buf), 0
	flush := func() {
		if runes > 0 {
			bounds = append(bounds, int32(start), int32(len(buf)))
			runes = 0
		}
		start = len(buf)
	}
	add := func(r rune) {
		buf = utf8.AppendRune(buf, r)
		runes++
	}
	var prev rune // the last rune of the current token
	letter := func(r rune) bool { return unicode.IsLetter(r) && !ideographic(r) }
	for i := 0; i < len(s); {
		r, w := esDecodeRune(s, i)
		i += w
		switch {
		case ideographic(r):
			flush()
			add(r)
			flush()
		case unicode.IsLetter(r) || unicode.IsDigit(r) || unicode.Is(unicode.Mn, r) && runes > 0 || r == '_':
			if runes == maxTokenLength {
				flush()
			}
			prev = unicode.ToLower(r)
			add(prev)
		case runes > 0 && i < len(s):
			next, _ := esDecodeRune(s, i)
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
				if runes == maxTokenLength {
					flush()
				}
				prev = r
				add(r)
			} else {
				flush()
			}
		default:
			flush()
		}
	}
	flush()
	return buf, bounds
}

// esTokens tokenizes as it did before its ASCII fast path: on this
// package's own source and docs and on random text mixing ASCII, Latin,
// Greek, Han, Hiragana, combining marks, digits and the characters that
// join the halves of a word.
func TestESTokens_SameAsReference(t *testing.T) {
	var texts []string
	files, _ := filepath.Glob("*.go")
	md, _ := filepath.Glob("*.md")
	for _, f := range append(files, md...) {
		b, err := os.ReadFile(f)
		if err == nil {
			texts = append(texts, string(b))
		}
	}
	alphabet := []rune("aZ09_ .,'’:;-\t\nÉéßΣσ漢字ひらがなカ\u0301\u0300٣¹²½'\uFF0E\u2024@#/x")
	rng := rand.New(rand.NewPCG(1, 2))
	for i := 0; i < 20000; i++ {
		var b strings.Builder
		for j := rng.IntN(40); j > 0; j-- {
			b.WriteRune(alphabet[rng.IntN(len(alphabet))])
		}
		if rng.IntN(10) == 0 {
			b.WriteString(strings.Repeat("a", 250+rng.IntN(20)))
		}
		texts = append(texts, b.String())
	}
	texts = append(texts, "\xff\xfeab\xc3", strings.Repeat("Ab1", 200))
	for _, s := range texts {
		wb, wbo := esTokensRef(s, nil, nil)
		gb, gbo := esTokens(s, nil, nil)
		if string(wb) != string(gb) || len(wbo) != len(gbo) {
			t.Fatalf("esTokens(%.80q): got %q, want %q", s, gb, wb)
		}
		for k := range wbo {
			if wbo[k] != gbo[k] {
				t.Fatalf("esTokens(%.80q): bounds differ at %d", s, k)
			}
		}
		gb2, _ := esTokens([]byte(s), nil, nil)
		if string(gb2) != string(wb) {
			t.Fatalf("esTokens([]byte %.80q) differs", s)
		}
	}
	_ = unicode.IsLetter
	_ = utf8.RuneSelf
}
