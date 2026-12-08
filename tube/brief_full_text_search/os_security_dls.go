package brief

import (
	"context"
	"encoding/binary"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"math/bits"
	"strings"
)

// Document- and field-level security (the Security plugin's dls, fls and
// masked_fields of a role's index_permissions).
//
// The coordinator computes, for the user and each index searched, an
// osSecRestrict and sends it with the shard scan (ESScanRPC.Restrict).
// The shard evaluates the request over restricted sources: fields FLS
// hides are gone and masked values are replaced by their hash, so a
// query, sort or aggregation on a hidden field sees nothing and the hits
// carry the restricted _source. The DLS queries (or'ed) are and'ed to the
// query as a constant score of 1, as OpenSearch 3.10.1 scores them; term
// statistics stay those of the whole shard.

// osSecDefaultSalt is plugins.security.compliance.salt's default.
const osSecDefaultSalt = "e1ukloTsQlOgPquJ"

type osSecRestrict struct {
	DLS     []json.RawMessage `json:"dls,omitempty"`
	Include []string          `json:"include,omitempty"` // fls: fields kept
	Exclude []string          `json:"exclude,omitempty"` // fls: ~fields dropped
	Masked  []string          `json:"masked,omitempty"`
	Salt    string            `json:"salt,omitempty"`
}

func (r *osSecRestrict) empty() bool {
	return r == nil || len(r.DLS) == 0 && len(r.Include) == 0 && len(r.Exclude) == 0 && len(r.Masked) == 0
}

// restrictFor gathers the restrictions of u's roles on index: from every
// index permission whose pattern matches it.
func (sn *osSecSnap) restrictFor(u *osSecUser, index, salt string) *osSecRestrict {
	r := &osSecRestrict{Salt: salt}
	roles := sn.of("roles")
	seen := map[string]bool{}
	for _, rn := range u.roles {
		role := roles[rn]
		if role == nil {
			continue
		}
		for _, x := range osSecArr(role["index_permissions"]) {
			ip, _ := x.(map[string]any)
			if ip == nil {
				continue
			}
			hit := false
			for _, p := range osSecStrings(ip["index_patterns"]) {
				if osSecMatch(osSecSubst(p, u), index) {
					hit = true
					break
				}
			}
			if !hit {
				continue
			}
			if d, ok := ip["dls"].(string); ok && strings.TrimSpace(d) != "" {
				d = osSecSubst(d, u)
				if !seen[d] && json.Valid([]byte(d)) {
					seen[d] = true
					r.DLS = append(r.DLS, json.RawMessage(d))
				}
			}
			for _, f := range osSecStrings(ip["fls"]) {
				if strings.HasPrefix(f, "~") || strings.HasPrefix(f, "!") {
					r.Exclude = append(r.Exclude, f[1:])
				} else {
					r.Include = append(r.Include, f)
				}
			}
			for _, f := range osSecStrings(ip["masked_fields"]) {
				// "field::algorithm" or "field::/regex/::replacement": Brief
				// masks with the default (salted BLAKE2b) only
				name, _, _ := strings.Cut(f, "::")
				r.Masked = append(r.Masked, name)
			}
		}
	}
	if r.empty() {
		return nil
	}
	return r
}

// secRestrict is the restriction, as JSON, of the request's user on
// index; nil without security, without a user or with none.
func (a *esAPI) secRestrict(ctx context.Context, index string) []byte {
	if a.sec == nil {
		return nil
	}
	u := osSecUserOf(ctx)
	if u == nil {
		return nil
	}
	sn, err := a.sec.load(ctx)
	if err != nil {
		return nil
	}
	r := sn.restrictFor(u, index, a.sec.salt())
	if r == nil {
		return nil
	}
	b, _ := json.Marshal(r)
	return b
}

func (s *osSecurity) salt() string {
	if s.cfg != nil && s.cfg.ComplianceSalt != "" {
		return s.cfg.ComplianceSalt
	}
	return osSecDefaultSalt
}

func parseRestrict(b []byte) (*osSecRestrict, error) {
	if len(b) == 0 {
		return nil, nil
	}
	var r osSecRestrict
	if err := json.Unmarshal(b, &r); err != nil {
		return nil, fmt.Errorf("restrict: %w", err)
	}
	return &r, nil
}

// query and's the DLS queries to q (JSON; empty is match_all), as a
// constant score of 1.
func (r *osSecRestrict) query(q []byte) []byte {
	if r == nil || len(r.DLS) == 0 {
		return q
	}
	var orig any = map[string]any{"match_all": map[string]any{}}
	if len(q) > 0 && string(q) != "null" {
		var m any
		if json.Unmarshal(q, &m) == nil && m != nil {
			orig = m
		}
	}
	var should []any
	for _, d := range r.DLS {
		var m any
		json.Unmarshal(d, &m)
		should = append(should, m)
	}
	dls := map[string]any{"constant_score": map[string]any{"filter": map[string]any{"bool": map[string]any{"should": should, "minimum_should_match": 1}}}}
	b, _ := json.Marshal(map[string]any{"bool": map[string]any{"must": []any{orig, dls}}})
	return b
}

// visible reports whether FLS keeps the field at path.
func (r *osSecRestrict) visible(path string) bool {
	for _, x := range r.Exclude {
		if osSecFieldMatch(x, path) {
			return false
		}
	}
	if len(r.Include) == 0 {
		return true
	}
	for _, x := range r.Include {
		if osSecFieldMatch(x, path) {
			return true
		}
	}
	return false
}

// keepsBelow reports whether FLS keeps some field under the object path.
func (r *osSecRestrict) keepsBelow(path string) bool {
	if len(r.Include) == 0 {
		return true
	}
	for _, x := range r.Include {
		if strings.HasPrefix(x, path+".") || strings.HasPrefix(x, "*") {
			return true
		}
	}
	return false
}

func (r *osSecRestrict) masked(path string) bool {
	for _, x := range r.Masked {
		if osSecFieldMatch(x, path) {
			return true
		}
	}
	return false
}

// osSecFieldMatch: pattern p names path or an object holding it.
func osSecFieldMatch(p, path string) bool {
	for {
		if osSecMatch(p, path) {
			return true
		}
		i := strings.LastIndexByte(path, '.')
		if i < 0 {
			return false
		}
		path = path[:i]
	}
}

// source is src restricted: FLS applied and masked values hashed; src is
// not changed.
func (r *osSecRestrict) source(src map[string]any) map[string]any {
	if r == nil || len(r.Include) == 0 && len(r.Exclude) == 0 && len(r.Masked) == 0 {
		return src
	}
	return r.object(src, "")
}

func (r *osSecRestrict) object(m map[string]any, prefix string) map[string]any {
	out := make(map[string]any, len(m))
	for k, v := range m {
		p := k
		if prefix != "" {
			p = prefix + "." + k
		}
		if sub, ok := v.(map[string]any); ok {
			if !r.visible(p) {
				if !r.keepsBelow(p) {
					continue
				}
				if o := r.object(sub, p); len(o) > 0 {
					out[k] = o
				}
				continue
			}
			out[k] = r.object(sub, p)
			continue
		}
		if !r.visible(p) {
			if l, ok := v.([]any); ok && r.keepsBelow(p) {
				if kept := r.array(l, p, true); len(kept) > 0 {
					out[k] = kept
				}
			}
			continue
		}
		out[k] = r.value(v, p)
	}
	return out
}

// array restricts the elements of a list at path; partial: only the
// objects' visible fields are kept.
func (r *osSecRestrict) array(l []any, p string, partial bool) []any {
	var out []any
	for _, e := range l {
		if sub, ok := e.(map[string]any); ok {
			if o := r.object(sub, p); len(o) > 0 || !partial {
				out = append(out, o)
			}
		} else if !partial {
			out = append(out, r.value(e, p))
		}
	}
	return out
}

func (r *osSecRestrict) value(v any, p string) any {
	switch x := v.(type) {
	case map[string]any:
		return r.object(x, p)
	case []any:
		return r.array(x, p, false)
	case nil:
		return nil
	}
	if !r.masked(p) {
		return v
	}
	var s string
	switch x := v.(type) {
	case string:
		s = x
	case bool:
		s = fmt.Sprint(x)
	default:
		b, _ := json.Marshal(x)
		s = string(b)
	}
	return osSecMask(s, r.Salt)
}

// osSecMask is OpenSearch's default masking: the hex of BLAKE2b-256 of
// the value, salted with the first 16 bytes of the compliance salt.
func osSecMask(v, salt string) string {
	var s [16]byte
	copy(s[:], salt)
	h := blake2bSalted([]byte(v), s)
	return hex.EncodeToString(h[:])
}

// restrictRecs is recs with their sources restricted.
func (r *osSecRestrict) restrictRecs(recs []DocRec) []DocRec {
	out := make([]DocRec, len(recs))
	for i, d := range recs {
		out[i] = d
		var src map[string]any
		if json.Unmarshal(d.Source, &src) == nil && src != nil {
			out[i].Source, _ = json.Marshal(r.source(src))
		}
	}
	return out
}

// ---------------- BLAKE2b with salt (RFC 7693) ----------------

var blake2bIV = [8]uint64{
	0x6a09e667f3bcc908, 0xbb67ae8584caa73b, 0x3c6ef372fe94f82b, 0xa54ff53a5f1d36f1,
	0x510e527fade682d1, 0x9b05688c2b3e6c1f, 0x1f83d9abfb41bd6b, 0x5be0cd19137e2179,
}

var blake2bSigma = [12][16]byte{
	{0, 1, 2, 3, 4, 5, 6, 7, 8, 9, 10, 11, 12, 13, 14, 15},
	{14, 10, 4, 8, 9, 15, 13, 6, 1, 12, 0, 2, 11, 7, 5, 3},
	{11, 8, 12, 0, 5, 2, 15, 13, 10, 14, 3, 6, 7, 1, 9, 4},
	{7, 9, 3, 1, 13, 12, 11, 14, 2, 6, 5, 10, 4, 0, 15, 8},
	{9, 0, 5, 7, 2, 4, 10, 15, 14, 1, 11, 12, 6, 8, 3, 13},
	{2, 12, 6, 10, 0, 11, 8, 3, 4, 13, 7, 5, 15, 14, 1, 9},
	{12, 5, 1, 15, 14, 13, 4, 10, 0, 7, 6, 3, 9, 2, 8, 11},
	{13, 11, 7, 14, 12, 1, 3, 9, 5, 0, 15, 4, 8, 6, 2, 10},
	{6, 15, 14, 9, 11, 3, 0, 8, 12, 2, 13, 7, 1, 4, 10, 5},
	{10, 2, 8, 4, 7, 6, 1, 5, 15, 11, 9, 14, 3, 12, 13, 0},
	{0, 1, 2, 3, 4, 5, 6, 7, 8, 9, 10, 11, 12, 13, 14, 15},
	{14, 10, 4, 8, 9, 15, 13, 6, 1, 12, 0, 2, 11, 7, 5, 3},
}

// blake2bSalted is unkeyed BLAKE2b-256 of data with a 16-byte salt
// (golang.org/x/crypto/blake2b takes no salt).
func blake2bSalted(data []byte, salt [16]byte) [32]byte {
	h := blake2bIV
	h[0] ^= 0x01010000 ^ 32
	h[4] ^= binary.LittleEndian.Uint64(salt[0:8])
	h[5] ^= binary.LittleEndian.Uint64(salt[8:16])
	var t uint64
	for {
		var block [128]byte
		n := copy(block[:], data)
		data = data[n:]
		t += uint64(n)
		last := len(data) == 0
		blake2bCompress(&h, &block, t, last)
		if last {
			break
		}
	}
	var out [32]byte
	for i := 0; i < 4; i++ {
		binary.LittleEndian.PutUint64(out[8*i:], h[i])
	}
	return out
}

func blake2bCompress(h *[8]uint64, block *[128]byte, t uint64, last bool) {
	var m [16]uint64
	for i := range m {
		m[i] = binary.LittleEndian.Uint64(block[8*i:])
	}
	var v [16]uint64
	copy(v[:8], h[:])
	copy(v[8:], blake2bIV[:])
	v[12] ^= t
	if last {
		v[14] = ^v[14]
	}
	g := func(a, b, c, d int, x, y uint64) {
		v[a] += v[b] + x
		v[d] = bits.RotateLeft64(v[d]^v[a], -32)
		v[c] += v[d]
		v[b] = bits.RotateLeft64(v[b]^v[c], -24)
		v[a] += v[b] + y
		v[d] = bits.RotateLeft64(v[d]^v[a], -16)
		v[c] += v[d]
		v[b] = bits.RotateLeft64(v[b]^v[c], -63)
	}
	for r := 0; r < 12; r++ {
		s := &blake2bSigma[r]
		g(0, 4, 8, 12, m[s[0]], m[s[1]])
		g(1, 5, 9, 13, m[s[2]], m[s[3]])
		g(2, 6, 10, 14, m[s[4]], m[s[5]])
		g(3, 7, 11, 15, m[s[6]], m[s[7]])
		g(0, 5, 10, 15, m[s[8]], m[s[9]])
		g(1, 6, 11, 12, m[s[10]], m[s[11]])
		g(2, 7, 8, 13, m[s[12]], m[s[13]])
		g(3, 4, 9, 14, m[s[14]], m[s[15]])
	}
	for i := 0; i < 8; i++ {
		h[i] ^= v[i] ^ v[i+8]
	}
}

// secDoc is d as the request's user may see it: nil if DLS hides it, its
// source restricted by FLS and masking.
func (a *esAPI) secDoc(ctx context.Context, index string, d *DocRec) (*DocRec, error) {
	if d == nil {
		return nil, nil
	}
	rs, err := parseRestrict(a.secRestrict(ctx, index))
	if err != nil || rs == nil {
		return d, err
	}
	out := rs.restrictRecs([]DocRec{*d})
	if len(rs.DLS) > 0 {
		st, err := a.state(ctx)
		if err != nil {
			return nil, err
		}
		var mb []byte
		if def := st.defs[index]; def != nil {
			mb, _ = json.Marshal(def.Mappings)
		}
		c, err := compileFor(mb, rs.query(nil), nil, nil, 0)
		if err != nil {
			return nil, err
		}
		if len(c.evalDocs(index, out, 0)) == 0 {
			return nil, nil
		}
	}
	return &out[0], nil
}
