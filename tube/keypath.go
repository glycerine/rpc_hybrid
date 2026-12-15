package tube

// Key paths: the nested directories of the key-value store.
// See KEYSPACE.md.
//
// People and the API name a directory with slash-separated text, such as
// "universe/solarsystem"; the empty string and "/" name the root. Inside
// a segment, "\/" and "\\" stand for a slash and a backslash.
//
// In yogadb every row of the key-value store has the form
//
//	kvRowPrefix enc(path) tag [key]
//
// where enc(path) is each segment, with its 0x00 bytes written 0x00 0xFF,
// followed by 0x00 0x01; and the tag is 0x00 0x00 for a directory's
// marker row, or 0x00 0x02 for a leaf, followed by the leaf's key. The
// encoding keeps byte order: rows sort by path, segment by segment, then
// by key. Under a path the marker comes first, then the leaves, then the
// child directories, and each of those groups, as well as each subtree,
// is one contiguous key range.

import (
	"fmt"
	"strings"
)

// kvRowPrefix starts every row of the key-value store, so that the whole
// tree is the key range [kvRowPrefix, kvRowEnd) and other rows in the
// same yogadb, such as parApplicationKey, stay outside it.
const (
	kvRowPrefix = "K"
	kvRowEnd    = "L"
)

const (
	segEnd    = "\x00\x01" // ends a directory segment
	tagMarker = "\x00\x00" // a directory's own marker row
	tagLeaf   = "\x00\x02" // starts a leaf's key
	tagLeafHi = "\x00\x03" // the first byte string after every leaf
	tagLink   = "\x00\x03" // starts a symbolic link's name
	tagLinkHi = "\x00\x04" // the first byte string after every link; child directories follow
)

// dirMarkerValue is the value of a directory's marker row.
var dirMarkerValue = []byte("dir")

// Path is a parsed key path: its segments from the root down. An empty
// Path is the root.
type Path []Key

// ParsePath parses slash-separated path text. A leading slash is
// optional; "" and "/" are the root. A segment may not be empty, and
// within a segment only "\/" and "\\" are escapes.
func ParsePath(s string) (Path, error) {
	s = strings.TrimPrefix(s, "/")
	if s == "" {
		return nil, nil
	}
	var p Path
	var seg []byte
	for i := 0; i < len(s); i++ {
		c := s[i]
		switch c {
		case '\\':
			if i+1 >= len(s) || (s[i+1] != '/' && s[i+1] != '\\') {
				return nil, fmt.Errorf("%w: bad escape in path '%v': only \\/ and \\\\ are allowed", ErrBadPath, s)
			}
			i++
			seg = append(seg, s[i])
		case '/':
			if len(seg) == 0 {
				return nil, fmt.Errorf("%w: empty segment in path '%v'", ErrBadPath, s)
			}
			p = append(p, Key(seg))
			seg = nil
		default:
			seg = append(seg, c)
		}
	}
	if len(seg) == 0 {
		return nil, fmt.Errorf("%w: empty segment in path '%v'", ErrBadPath, s)
	}
	return append(p, Key(seg)), nil
}

// mustParsePath parses text that the caller knows is valid.
func mustParsePath(s string) Path {
	p, err := ParsePath(s)
	panicOn(err)
	return p
}

// String writes p as path text, with a leading slash: "/" for the root,
// "/universe/solarsystem" below it.
func (p Path) String() string {
	var b strings.Builder
	for _, seg := range p {
		b.WriteByte('/')
		for i := 0; i < len(seg); i++ {
			if seg[i] == '/' || seg[i] == '\\' {
				b.WriteByte('\\')
			}
			b.WriteByte(seg[i])
		}
	}
	if b.Len() == 0 {
		return "/"
	}
	return b.String()
}

// Text returns p as path text of type Key, as tickets carry it.
func (p Path) Text() Key { return Key(p.String()) }

func (p Path) IsRoot() bool { return len(p) == 0 }

// Parent is p without its last segment; the root is its own parent.
func (p Path) Parent() Path {
	if len(p) == 0 {
		return nil
	}
	return p[: len(p)-1 : len(p)-1]
}

// Child is p with name appended. It never shares p's backing array.
func (p Path) Child(name Key) Path {
	c := make(Path, len(p), len(p)+1)
	copy(c, p)
	return append(c, name)
}

func (p Path) Equal(q Path) bool {
	if len(p) != len(q) {
		return false
	}
	for i := range p {
		if p[i] != q[i] {
			return false
		}
	}
	return true
}

// Contains reports whether q is p or lies below p.
func (p Path) Contains(q Path) bool {
	return len(q) >= len(p) && p.Equal(q[:len(p)])
}

// encPath is enc(p): the bytes after kvRowPrefix that name p.
func encPath(p Path) string {
	n := 0
	for _, seg := range p {
		n += len(seg) + 2 + strings.Count(string(seg), "\x00")
	}
	var b strings.Builder
	b.Grow(n)
	for _, seg := range p {
		for i := 0; i < len(seg); i++ {
			if seg[i] == 0 {
				b.WriteString("\x00\xff")
			} else {
				b.WriteByte(seg[i])
			}
		}
		b.WriteString(segEnd)
	}
	return b.String()
}

// subtreeStart is the first row key of p's subtree.
func subtreeStart(p Path) string { return kvRowPrefix + encPath(p) }

// subtreeEnd is the first row key past p's subtree.
func subtreeEnd(p Path) string {
	if len(p) == 0 {
		return kvRowEnd
	}
	return prefixEnd(subtreeStart(p))
}

func dirMarkerRow(p Path) string { return kvRowPrefix + encPath(p) + tagMarker }

func leafRow(p Path, key Key) string { return leafRowBase(p) + string(key) }

// leafRowBase is the start of p's leaf rows: append a key to get its row.
func leafRowBase(p Path) string { return kvRowPrefix + encPath(p) + tagLeaf }

// leafRowsEnd is the first row key past p's leaves.
func leafRowsEnd(p Path) string { return kvRowPrefix + encPath(p) + tagLeafHi }

func linkRow(p Path, name Key) string { return linkRowBase(p) + string(name) }

// linkRowBase is the start of p's symbolic link rows.
func linkRowBase(p Path) string { return kvRowPrefix + encPath(p) + tagLink }

// linkRowsEnd is the first row key past p's links: p's child
// directories start here.
func linkRowsEnd(p Path) string { return kvRowPrefix + encPath(p) + tagLinkHi }

// rowKind tells a directory marker row from a leaf row and a link row.
type rowKind int

const (
	rowMarker rowKind = 1
	rowLeaf   rowKind = 2
	rowLink   rowKind = 3
)

// decodeRow splits a row key into its path, its kind and, for a leaf,
// its key or link name. ok is false for any key that is not a row of the store.
func decodeRow(k string) (p Path, kind rowKind, key Key, ok bool) {
	if !strings.HasPrefix(k, kvRowPrefix) {
		return nil, 0, "", false
	}
	k = k[len(kvRowPrefix):]
	var seg []byte
	for i := 0; i < len(k); i++ {
		if k[i] != 0 {
			seg = append(seg, k[i])
			continue
		}
		if i+1 >= len(k) {
			return nil, 0, "", false
		}
		switch k[i+1] {
		case 0xff:
			seg = append(seg, 0)
			i++
		case 0x01:
			if len(seg) == 0 {
				return nil, 0, "", false
			}
			p = append(p, Key(seg))
			seg = nil
			i++
		case 0x00:
			if len(seg) != 0 || i+2 != len(k) {
				return nil, 0, "", false
			}
			return p, rowMarker, "", true
		case 0x02:
			if len(seg) != 0 {
				return nil, 0, "", false
			}
			return p, rowLeaf, Key(k[i+2:]), true
		case 0x03:
			if len(seg) != 0 {
				return nil, 0, "", false
			}
			return p, rowLink, Key(k[i+2:]), true
		default:
			return nil, 0, "", false
		}
	}
	return nil, 0, "", false
}

// firstSegmentAfter returns the segment of row k that follows the
// encoded path enc, which k must start with.
func firstSegmentAfter(k string, enc string) (Key, bool) {
	rest := k[len(enc):]
	var seg []byte
	for i := 0; i < len(rest); i++ {
		if rest[i] != 0 {
			seg = append(seg, rest[i])
			continue
		}
		if i+1 >= len(rest) {
			return "", false
		}
		switch rest[i+1] {
		case 0xff:
			seg = append(seg, 0)
			i++
		case 0x01:
			if len(seg) == 0 {
				return "", false
			}
			return Key(seg), true
		default:
			return "", false
		}
	}
	return "", false
}
