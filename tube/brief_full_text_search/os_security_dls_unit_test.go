package brief

import (
	"strings"
	"testing"
)

// The masking hash is BLAKE2b-256 with a 16-byte salt (RFC 7693), as
// OpenSearch's default masked_fields algorithm: checked against Python's
// hashlib.blake2b(v, digest_size=32, salt=s), including inputs of one
// block and more.
func TestOS_SecurityMaskHash(t *testing.T) {
	for _, c := range []struct{ v, salt, want string }{
		{"111-11", "ZYh9%S*Rdkn@KSVO", "d0e970f9e5289e614b4a7f1b1c28dacc1e1c1f8659d075088c45a572b0c5888d"},
		{"111-11", "e1ukloTsQlOgPquJ", "cec88fbd7a4a34c124f4550d91620fcd8aecb09603e271dfab340f0f4bf63d48"},
		{strings.Repeat("z", 0), "e1ukloTsQlOgPquJ", "cecc9deb0f9770e3c6b9f7bae96304e6c34793b14d2d647c3b8a938df2eaf179"},
		{strings.Repeat("z", 127), "e1ukloTsQlOgPquJ", "1dae23761eea1bbaf9e974e3043373a6ccd52dbfeb6552a21b82bce6741aa1bc"},
		{strings.Repeat("z", 128), "e1ukloTsQlOgPquJ", "57099d8ddfc685b1162b2a019b20215f2b003333028e8a09b48a03ec13da56d4"},
		{strings.Repeat("z", 129), "e1ukloTsQlOgPquJ", "82b8909250ce3dad6bb36da7a075ca67702ab6f3dd62f425fa916488853b9d82"},
		{strings.Repeat("z", 300), "e1ukloTsQlOgPquJ", "62f986f97793092acd0a123eed7332d5e78a620afcb21723066cedf9674a7367"},
	} {
		if got := osSecMask(c.v, c.salt); got != c.want {
			t.Errorf("mask(%q, %q) = %s, want %s", c.v, c.salt, got, c.want)
		}
	}
}

// FLS keeps included fields (and the objects that hold them), drops
// ~excluded ones, and masks values inside arrays.
func TestOS_SecurityRestrictSource(t *testing.T) {
	src := map[string]any{"a": 1, "b": map[string]any{"c": 2, "d": 3}, "e": []any{map[string]any{"c": "x", "f": "y"}}, "g": []any{"p", "q"}}
	inc := &osSecRestrict{Include: []string{"a", "b.c", "e.c"}}
	if got := js(inc.source(src)); got != `{"a":1,"b":{"c":2},"e":[{"c":"x"}]}` {
		t.Errorf("include: %s", got)
	}
	exc := &osSecRestrict{Exclude: []string{"b.d", "e"}}
	if got := js(exc.source(src)); got != `{"a":1,"b":{"c":2},"g":["p","q"]}` {
		t.Errorf("exclude: %s", got)
	}
	m := &osSecRestrict{Masked: []string{"g"}, Salt: osSecDefaultSalt}
	got := m.source(src)["g"].([]any)
	if len(got) != 2 || got[0] != osSecMask("p", osSecDefaultSalt) || got[1] != osSecMask("q", osSecDefaultSalt) {
		t.Errorf("masked array: %v", got)
	}
}
