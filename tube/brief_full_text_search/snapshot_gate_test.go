package brief

import (
	"fmt"
	"path/filepath"
	"testing"
	"time"
)

// TestShard_SecondImageWaitsForFirst: a shard gives one file-copy image
// at a time (yogadb has one snapshot). A second SnapshotDocs while an
// image is held, or while its End is still exporting (yogadb's "snapshot
// is ending"), must wait and then succeed, not fail with ErrNoFileCopy:
// that made the copy fall back to pages whenever two members needed a
// copy close together (seen on an M5: b's copy was ending as c's began).
func TestShard_SecondImageWaitsForFirst(t *testing.T) {
	sess := NewSession() // this goroutine's
	defer sess.Close()
	dir := t.TempDir()
	s, err := OpenShard(ShardConfig{Key: ShardKey{"img", 0}, UUID: "u", Dir: dir})
	if err != nil {
		t.Fatal(err)
	}
	defer s.Close()
	var reqs []WriteReq
	for i := 0; i < 50; i++ {
		reqs = append(reqs, idx(fmt.Sprintf("d%03d", i), "body", "words"))
	}
	if _, _, err := s.ApplyPrimary(sess, 1, reqs); err != nil {
		t.Fatal(err)
	}
	im1, err := s.SnapshotDocs(sess, filepath.Join(dir, "view1"))
	if err != nil {
		t.Fatal(err)
	}
	type res struct {
		im  *DocImage
		err error
	}
	second := make(chan res, 1)
	go func() {
		sess := NewSession() // this goroutine's
		defer sess.Close()
		im, err := s.SnapshotDocs(sess, filepath.Join(dir, "view2"))
		second <- res{im, err}
	}()
	select {
	case r := <-second:
		t.Fatalf("second image did not wait for the first: %v", r.err)
	case <-time.After(300 * time.Millisecond):
	}
	if err := im1.End(sess); err != nil {
		t.Fatal(err)
	}
	select {
	case r := <-second:
		if r.err != nil {
			t.Fatalf("second image after the first ended: %v", r.err)
		}
		if r.im.LCP != 50 {
			t.Fatalf("second image LCP %d", r.im.LCP)
		}
		r.im.End(sess)
	case <-time.After(30 * time.Second):
		t.Fatal("second image never came")
	}
}
