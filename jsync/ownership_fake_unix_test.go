//go:build unix

package jsync

import (
	"os"
	"sync"
	"syscall"
	"testing"
)

// fakeOwners stands in for the kernel's owner records, so the ownership
// tests run as an ordinary user: jsync reads and sets owners through it,
// and runs as a privileged receiver. Files are keyed by device and inode,
// which renames keep. A file nobody has set an owner for reports
// unsetUID:unsetGID, an owner no real file has, so a transfer that failed
// to restore ownership cannot pass by leaving the test user's own IDs.
type fakeOwners struct {
	mu     sync.Mutex
	owners map[[2]uint64][2]uint32
}

const unsetUID, unsetGID = 4242421, 4242423

func installFakeOwners(t *testing.T) *fakeOwners {
	t.Helper()
	f := &fakeOwners{owners: map[[2]uint64][2]uint32{}}
	oldOwnership, oldPrivileged, oldChown := fileOwnership, privilegedReceiver, lchown
	fileOwnership = f.ownership
	privilegedReceiver = func() bool { return true }
	lchown = f.lchown
	t.Cleanup(func() { fileOwnership, privilegedReceiver, lchown = oldOwnership, oldPrivileged, oldChown })
	return f
}

func inodeKey(fi os.FileInfo) ([2]uint64, bool) {
	st, ok := fi.Sys().(*syscall.Stat_t)
	if !ok {
		return [2]uint64{}, false
	}
	return [2]uint64{uint64(st.Dev), uint64(st.Ino)}, true
}

func (f *fakeOwners) ownership(fi os.FileInfo) (bool, uint32, uint32) {
	key, ok := inodeKey(fi)
	if !ok {
		return false, 0, 0
	}
	f.mu.Lock()
	defer f.mu.Unlock()
	if o, ok := f.owners[key]; ok {
		return true, o[0], o[1]
	}
	return true, unsetUID, unsetGID
}

// lchown is os.Lchown's semantics on the table: -1 keeps that ID.
func (f *fakeOwners) lchown(path string, uid, gid int) error {
	fi, err := os.Lstat(path)
	if err != nil {
		return &os.PathError{Op: "lchown", Path: path, Err: err}
	}
	key, _ := inodeKey(fi)
	f.mu.Lock()
	defer f.mu.Unlock()
	o, ok := f.owners[key]
	if !ok {
		o = [2]uint32{unsetUID, unsetGID}
	}
	if uid != -1 {
		o[0] = uint32(uid)
	}
	if gid != -1 {
		o[1] = uint32(gid)
	}
	f.owners[key] = o
	return nil
}

// owner reports path's owner as jsync sees it.
func (f *fakeOwners) owner(t *testing.T, path string) (uint32, uint32) {
	t.Helper()
	fi, err := os.Lstat(path)
	if err != nil {
		t.Fatal(err)
	}
	_, uid, gid := f.ownership(fi)
	return uid, gid
}

// set gives path an owner, as the test's setup would with chown as root.
func (f *fakeOwners) set(t *testing.T, path string, uid, gid int) {
	t.Helper()
	if err := f.lchown(path, uid, gid); err != nil {
		t.Fatal(err)
	}
}
