package tube

import (
	"errors"
	"fmt"

	"github.com/glycerine/yogadb"
)

// Symbolic links: see "Symbolic links" in KEYSPACE.md.
//
// A link is a row linkRow(dir, name) whose value is the target's
// absolute path text. The server follows links while it applies an
// operation, reading only replicated state, so every replica follows
// them the same way.

// The Vtype of the leaves ListDir returns, and of Resolve's and
// Readlink's replies.
const (
	VtypeDir     = "tube/dir"     // a child directory
	VtypeSymlink = "tube/symlink" // a symbolic link; Value is the target's path text
	VtypeKey     = "tube/key"     // Resolve's answer when the path names a key
)

// AllowSymlinkBacklink, when false, keeps symbolic links from ever
// making a cycle: MakeSymlink accepts only a target strictly below the
// link's own directory, not through the link's own name, and past no
// other symbolic link; and MoveDir carries the targets of the links it
// moves along with them. See "Links only point down" in KEYSPACE.md.
// When true, a link may point anywhere, and following one may loop
// until ErrLinkLoop.
const AllowSymlinkBacklink = false

// allowSymlinkBacklink is AllowSymlinkBacklink, except that tests of
// cycles and of links across the tree set it to true.
var allowSymlinkBacklink = AllowSymlinkBacklink

// downwardTarget checks target against the rule that holds when
// allowSymlinkBacklink is false, for a link named name whose directory
// was given as given and is really d. It returns the target to store:
// target with given replaced by d, so a target written through the
// same links as the link's own path is accepted.
func downwardTarget(tx yogadb.ReadOnlyDB, given, d Path, name Key, target Path) (Path, error) {
	refuse := func(why string, args ...any) error {
		return &parValidationError{fmt.Errorf("%w: link '%v' in '%v' to '%v': %v", ErrSymlinkBacklink, name, d, target, fmt.Sprintf(why, args...))}
	}
	var tail Path
	switch {
	case d.Contains(target):
		tail = target[len(d):]
	case given.Contains(target):
		tail = target[len(given):]
	default:
		return nil, refuse("the target is not below the link's directory")
	}
	if len(tail) == 0 {
		return nil, refuse("the target is the link's own directory")
	}
	if tail[0] == name {
		return nil, refuse("the target lies through the link itself")
	}
	real := append(append(Path(nil), d...), tail...)
	for i := len(d); i < len(real); i++ {
		_, found, _, _, err := tx.Get(linkRow(real[:i], real[i]))
		if err != nil {
			return nil, err
		}
		if found {
			return nil, refuse("'%v' on the way is a symbolic link", real[:i+1])
		}
	}
	return real, nil
}

// maxLinkHops is how many links one operation may follow before it
// fails with ErrLinkLoop. Linux allows 40 too.
const maxLinkHops = 40

// linkWalk follows symbolic links within one operation, counting them.
type linkWalk struct {
	hops int
	// dangling, once set, describes a link that pointed at no directory:
	// the walk stopped there. (A nil Path cannot say so: it is the root.)
	dangling error
}

// follow returns the target of the link named name in directory dir,
// if there is one.
func (w *linkWalk) follow(tx yogadb.ReadOnlyDB, dir Path, name Key) (target Path, isLink bool, err error) {
	val, found, _, _, err := tx.Get(linkRow(dir, name))
	if err != nil || !found {
		return nil, false, err
	}
	w.hops++
	if w.hops > maxLinkHops {
		return nil, true, &parValidationError{fmt.Errorf("%w: followed %v links, the last '%v' in '%v'", ErrLinkLoop, maxLinkHops, name, dir)}
	}
	target, err = ParsePath(string(val))
	if err != nil {
		return nil, true, fmt.Errorf("corrupt symbolic link '%v' in '%v': %w", name, dir, err)
	}
	return target, true, nil
}

func (w *linkWalk) setDangling(dir Path, name Key, target Path) {
	w.dangling = &parValidationError{fmt.Errorf("%w: symbolic link '%v' in '%v' points at '%v', which is not a directory", ErrKeyNotFound, name, dir, target)}
}

// dir resolves p as a directory, following any links on its path.
//
// real is p with every link replaced. When a segment is neither a
// directory nor a link, real holds the rest of p literally and exists is
// false: a write makes those directories (mkdir -p). When a link on the
// way points at something that is not a directory, w.dangling says which
// and real means nothing.
//
// A path that exists literally costs one lookup: by invariant I1 it has
// no links on it.
func (w *linkWalk) dir(tx yogadb.ReadOnlyDB, p Path) (real Path, exists bool, err error) {
	if exists, err = dirExistsTx(tx, p); err != nil || exists {
		return p, exists, err
	}
	var cur Path
	for i, seg := range p {
		child := cur.Child(seg)
		ex, err := dirExistsTx(tx, child)
		if err != nil {
			return nil, false, err
		}
		if ex {
			cur = child
			continue
		}
		target, isLink, err := w.follow(tx, cur, seg)
		if err != nil {
			return nil, false, err
		}
		if !isLink {
			return append(child, p[i+1:]...), false, nil
		}
		treal, tex, err := w.dir(tx, target)
		if err != nil || w.dangling != nil {
			return nil, false, err
		}
		if !tex {
			w.setDangling(cur, seg, target)
			return nil, false, nil
		}
		cur = treal
	}
	return cur, true, nil
}

// lastDir resolves p's parent, following links, and then takes p's last
// segment literally: what DeleteDir and MoveDir act on. isLink is true
// when that segment names a link instead of a directory. The root
// resolves to itself.
func (w *linkWalk) lastDir(tx yogadb.ReadOnlyDB, p Path) (real Path, exists, isLink bool, err error) {
	if p.IsRoot() {
		return nil, true, false, nil
	}
	d, ex, err := w.dir(tx, p.Parent())
	if err != nil || w.dangling != nil || !ex {
		return nil, false, false, err
	}
	name := p[len(p)-1]
	real = d.Child(name)
	if exists, err = dirExistsTx(tx, real); err != nil || exists {
		return real, exists, false, err
	}
	_, found, _, _, err := tx.Get(linkRow(d, name))
	return real, false, found, err
}

// leaf resolves key in directory p, following links on p and, when key
// names a link, to the link's target key. When a link points at
// something that cannot hold a key, w.dangling says which. The directory
// returned may not exist; see dir.
func (w *linkWalk) leaf(tx yogadb.ReadOnlyDB, p Path, key Key) (dir Path, rkey Key, err error) {
	dir, _, err = w.dir(tx, p)
	if err != nil || w.dangling != nil {
		return nil, "", err
	}
	for {
		_, found, _, _, err := tx.Get(leafRow(dir, key))
		if err != nil || found {
			return dir, key, err
		}
		target, isLink, err := w.follow(tx, dir, key)
		if err != nil || !isLink {
			return dir, key, err
		}
		if target.IsRoot() {
			w.setDangling(dir, key, target)
			return nil, "", nil
		}
		td, tex, err := w.dir(tx, target.Parent())
		if err != nil || w.dangling != nil {
			return nil, "", err
		}
		if !tex {
			w.dangling = &parValidationError{fmt.Errorf("%w: symbolic link '%v' in '%v' points into '%v', which does not exist", ErrKeyNotFound, key, dir, target.Parent())}
			return nil, "", nil
		}
		dir, key = td, target[len(target)-1]
	}
}

// viewErr splits an error from a read: a validation error (a link loop,
// say) fails the operation, and must not fault a PAR transaction, so it
// is handed back through opErr instead.
func viewErr(err error, opErr *error) error {
	var v *parValidationError
	if errors.As(err, &v) {
		*opErr = v.err
		return nil
	}
	return err
}

// MakeSymlink makes a symbolic link at linkText pointing at targetText,
// making missing directories on the link's path. The target need not
// exist. It fails with ErrNameInUse if the link's directory already
// holds a key, a link or a directory of that name, and, unless
// AllowSymlinkBacklink, with ErrSymlinkBacklink if the target is not
// strictly below the link's directory or lies through a link.
func (s *KVStore) MakeSymlink(linkText, targetText Key) error {
	lp, err := parsePathArg(linkText)
	if err != nil {
		return err
	}
	if lp.IsRoot() {
		return fmt.Errorf("%w: the root cannot be a symbolic link", ErrBadPath)
	}
	target, err := parsePathArg(targetText)
	if err != nil {
		return err
	}
	if err := s.ensureDB(); err != nil {
		return err
	}
	name := lp[len(lp)-1]
	return s.parUpdate(func(tx *yogadb.WriteTx) error {
		w := &linkWalk{}
		d, exists, err := w.dir(tx, lp.Parent())
		if err != nil {
			return err
		}
		if w.dangling != nil {
			return w.dangling
		}
		row := linkRow(d, name)
		if err := rowSizeError(row); err != nil {
			return err
		}
		if exists {
			inUse := func(what string) error {
				return &parValidationError{fmt.Errorf("%w: '%v' already holds a %v named '%v'", ErrNameInUse, d, what, name)}
			}
			if ex, err := dirExistsTx(tx, d.Child(name)); err != nil || ex {
				if err != nil {
					return err
				}
				return inUse("directory")
			}
			for _, r := range []struct{ row, what string }{{leafRow(d, name), "key"}, {row, "symbolic link"}} {
				_, found, _, _, err := tx.Get(r.row)
				if err != nil {
					return err
				}
				if found {
					return inUse(r.what)
				}
			}
		}
		if !allowSymlinkBacklink {
			if target, err = downwardTarget(tx, lp.Parent(), d, name, target); err != nil {
				return err
			}
		}
		if err := ensureDirTx(tx, d); err != nil {
			return err
		}
		_, err = tx.Put(row, []byte(target.String()), 0)
		return err
	})
}

// DeleteLink deletes the symbolic link key in directory pathText,
// following links on the path but not the link itself. found is false
// if there was no such link.
func (s *KVStore) DeleteLink(pathText, key Key) (found bool, err error) {
	p, err := parsePathArg(pathText)
	if err != nil {
		return false, err
	}
	if err := s.ensureDB(); err != nil {
		return false, err
	}
	err = s.parUpdate(func(tx *yogadb.WriteTx) error {
		w := &linkWalk{}
		d, exists, err := w.dir(tx, p)
		if err != nil || !exists {
			return err
		}
		row := linkRow(d, key)
		if _, found, _, _, err = tx.Get(row); err != nil || !found {
			return err
		}
		return tx.Delete(row)
	})
	return found, err
}

// ResolveLeaf returns where a write of key in directory pathText goes:
// links on the path, and a link named key, are followed. The directory
// it returns may not exist yet; writing makes it.
func (s *KVStore) ResolveLeaf(pathText, key Key) (realPath, realKey Key, err error) {
	p, err := parsePathArg(pathText)
	if err != nil {
		return "", "", err
	}
	if err := s.ensureDB(); err != nil {
		return "", "", err
	}
	var opErr error
	err = s.parView(func(tx yogadb.ReadOnlyDB) error {
		w := &linkWalk{}
		d, k, err := w.leaf(tx, p, key)
		if err != nil {
			return viewErr(err, &opErr)
		}
		if w.dangling != nil {
			return viewErr(w.dangling, &opErr)
		}
		realPath, realKey = d.Text(), k
		return nil
	})
	if err == nil {
		err = opErr
	}
	return
}

// linksTx lists the symbolic links of directory p: name and target text.
func linksTx(tx yogadb.ReadOnlyDB, p Path) (names []Key, targets []string) {
	base := linkRowBase(p)
	tx.AscendRange(base, linkRowsEnd(p), func(k string, v []byte, _ uint64, _ yogadb.HLC) bool {
		names = append(names, Key(k[len(base):]))
		targets = append(targets, string(v))
		return true
	})
	return
}

// Resolve returns the real path pathText names, with every link on it
// followed, the last segment's too, as realpath does. vtype is VtypeDir
// when it names a directory (the root resolves to "/"), or VtypeKey when
// its last segment, after following, is a key and not a directory. A
// directory wins when a key and a directory share the name. It fails
// with ErrKeyNotFound when the path names nothing or a link on it
// dangles, and with ErrLinkLoop past maxLinkHops links.
func (s *KVStore) Resolve(pathText Key) (real Key, vtype string, err error) {
	p, err := parsePathArg(pathText)
	if err != nil {
		return "", "", err
	}
	if err := s.ensureDB(); err != nil {
		return "", "", err
	}
	var opErr error
	err = s.parView(func(tx yogadb.ReadOnlyDB) error {
		w := &linkWalk{}
		d, exists, err := w.dir(tx, p)
		if err != nil {
			return viewErr(err, &opErr)
		}
		if exists && w.dangling == nil {
			real, vtype = Key(d.String()), VtypeDir
			return nil
		}
		// Not a directory: a key, perhaps through a link. A walk that
		// stopped at a link to a key set dangling above, so start over.
		notFound := w.dangling
		if !p.IsRoot() {
			kw := &linkWalk{}
			kd, k, err := kw.leaf(tx, p.Parent(), p[len(p)-1])
			if err != nil {
				return viewErr(err, &opErr)
			}
			if kw.dangling == nil {
				_, found, _, _, err := tx.Get(leafRow(kd, k))
				if err != nil {
					return err
				}
				if found {
					real, vtype = Key(kd.Child(k).String()), VtypeKey
					return nil
				}
			} else if notFound == nil {
				notFound = kw.dangling
			}
		}
		if notFound == nil {
			notFound = &parValidationError{fmt.Errorf("%w: '%v' names no directory or key", ErrKeyNotFound, p)}
		}
		return viewErr(notFound, &opErr)
	})
	if err == nil {
		err = opErr
	}
	if err != nil {
		return "", "", err
	}
	return real, vtype, nil
}

// Readlink returns the target text of the link name in directory
// pathText, without following it, as readlink does. Links on pathText
// are followed. It fails with ErrNotSymlink when name is a key or a
// directory, and with ErrKeyNotFound when it is nothing or the
// directory does not exist.
func (s *KVStore) Readlink(pathText, name Key) (target Key, err error) {
	p, err := parsePathArg(pathText)
	if err != nil {
		return "", err
	}
	if err := s.ensureDB(); err != nil {
		return "", err
	}
	var opErr error
	err = s.parView(func(tx yogadb.ReadOnlyDB) error {
		w := &linkWalk{}
		d, exists, err := w.dir(tx, p)
		if err != nil {
			return viewErr(err, &opErr)
		}
		if w.dangling != nil {
			return viewErr(w.dangling, &opErr)
		}
		if !exists {
			return viewErr(&parValidationError{fmt.Errorf("%w: no directory '%v'", ErrKeyNotFound, p)}, &opErr)
		}
		val, found, _, _, err := tx.Get(linkRow(d, name))
		if err != nil {
			return err
		}
		if found {
			target = Key(val)
			return nil
		}
		isDir, err := dirExistsTx(tx, d.Child(name))
		if err != nil {
			return err
		}
		_, isKey, _, _, err := tx.Get(leafRow(d, name))
		if err != nil {
			return err
		}
		if isDir || isKey {
			return viewErr(&parValidationError{fmt.Errorf("%w: '%v' in '%v'", ErrNotSymlink, name, d)}, &opErr)
		}
		return viewErr(&parValidationError{fmt.Errorf("%w: no '%v' in '%v'", ErrKeyNotFound, name, d)}, &opErr)
	})
	if err == nil {
		err = opErr
	}
	if err != nil {
		return "", err
	}
	return target, nil
}
