package tube

import (
	"context"
	"time"
)

// Dir is a handle on one directory of the key-value tree, for programs
// that build paths from parts instead of formatting path text. Its
// methods make the same tickets as the Session methods they call. A ctx
// of nil uses the session's.
//
//	d := sess.Dir(tube.Path{"universe", "solarsystem"})
//	d.Write(ctx, "sun", tube.Val("G2V"), 0, "", 0, false)
type Dir struct {
	sess *Session
	path Path
}

// Dir returns a handle on directory p. It does not create it: writes
// do, and MakeDir does.
func (s *Session) Dir(p Path) *Dir {
	return &Dir{sess: s, path: append(Path(nil), p...)}
}

// DirAt parses path text, then returns a handle on that directory.
func (s *Session) DirAt(text string) (*Dir, error) {
	p, err := ParsePath(text)
	if err != nil {
		return nil, err
	}
	return s.Dir(p), nil
}

// Path is the directory's path.
func (d *Dir) Path() Path { return append(Path(nil), d.path...) }

// Child is a handle on the child directory name.
func (d *Dir) Child(name Key) *Dir { return &Dir{sess: d.sess, path: d.path.Child(name)} }

func (d *Dir) Write(ctx context.Context, key Key, val Val, waitForDur time.Duration, vtype string, leaseDur time.Duration, leaseAutoDel bool) (*Ticket, error) {
	return d.sess.Write(ctx, d.path.Text(), key, val, waitForDur, vtype, leaseDur, leaseAutoDel)
}

func (d *Dir) CAS(ctx context.Context, key Key, oldVal, newVal Val, waitForDur time.Duration, newVtype string, leaseDur time.Duration, leaseAutoDel bool, oldVersionCAS, oldLeaseEpochCAS int64) (*Ticket, error) {
	return d.sess.CAS(ctx, d.path.Text(), key, oldVal, newVal, waitForDur, newVtype, leaseDur, leaseAutoDel, oldVersionCAS, oldLeaseEpochCAS)
}

func (d *Dir) Read(ctx context.Context, key Key, waitForDur time.Duration) (*Ticket, error) {
	return d.sess.Read(ctx, d.path.Text(), key, waitForDur)
}

func (d *Dir) DeleteKey(ctx context.Context, key Key, waitForDur time.Duration) (*Ticket, error) {
	return d.sess.DeleteKey(ctx, d.path.Text(), key, waitForDur)
}

func (d *Dir) ReadKeyRange(ctx context.Context, key, keyEndx Key, descend bool, waitForDur time.Duration) (*Ticket, error) {
	return d.sess.ReadKeyRange(ctx, d.path.Text(), key, keyEndx, descend, waitForDur)
}

func (d *Dir) ReadPrefixRange(ctx context.Context, prefix Key, descend bool, waitForDur time.Duration) (*Ticket, error) {
	return d.sess.ReadPrefixRange(ctx, d.path.Text(), prefix, descend, waitForDur)
}

// ShowKeys lists the directory's keys.
func (d *Dir) ShowKeys(ctx context.Context, waitForDur time.Duration) (*Ticket, error) {
	return d.sess.ShowKeys(ctx, d.path.Text(), waitForDur)
}

// List lists the directory's child directories.
func (d *Dir) List(ctx context.Context, waitForDur time.Duration) (*Ticket, error) {
	return d.sess.ListDir(ctx, d.path.Text(), waitForDur)
}

// MakeDir makes the directory and any missing parents.
func (d *Dir) MakeDir(ctx context.Context, waitForDur time.Duration) (*Ticket, error) {
	return d.sess.MakeDir(ctx, d.path.Text(), waitForDur)
}

// DeleteDir deletes the directory; see TubeNode.DeleteDir.
func (d *Dir) DeleteDir(ctx context.Context, recursive bool, waitForDur time.Duration) (*Ticket, error) {
	return d.sess.DeleteDir(ctx, d.path.Text(), recursive, waitForDur)
}

// Symlink makes a symbolic link named name in this directory, pointing
// at target.
func (d *Dir) Symlink(ctx context.Context, target Path, name Key, waitForDur time.Duration) (*Ticket, error) {
	return d.sess.Symlink(ctx, target.Text(), d.path.Child(name).Text(), waitForDur)
}

// Resolve returns, in tkt.Val, the real path of d, with every link
// on it followed; tkt.Vtype is VtypeDir or VtypeKey.
func (d *Dir) Resolve(ctx context.Context, waitForDur time.Duration) (*Ticket, error) {
	return d.sess.Resolve(ctx, d.path.Text(), waitForDur)
}

// Readlink returns, in tkt.Val, the target of the link name in d,
// without following it.
func (d *Dir) Readlink(ctx context.Context, name Key, waitForDur time.Duration) (*Ticket, error) {
	return d.sess.Readlink(ctx, d.path.Text(), name, waitForDur)
}

// MoveTo moves the directory, with everything below it, to newPath. On
// success the handle names the new place.
func (d *Dir) MoveTo(ctx context.Context, newPath Path, waitForDur time.Duration) (*Ticket, error) {
	tkt, err := d.sess.MoveDir(ctx, d.path.Text(), newPath.Text(), waitForDur)
	if err == nil {
		d.path = append(Path(nil), newPath...)
	}
	return tkt, err
}
