package brief

import (
	"errors"
	"fmt"
	"testing"
)

// A shard's store writes are batches (storeTx): reads inside a write see
// its own pending writes, range deletes cover committed and pending keys
// within their bounds, and a write whose callback fails writes nothing.
func TestStoreTx_ReadsOwnWritesAndDeletesRanges(t *testing.T) {
	sess := NewSession() // this goroutine's
	defer sess.Close()
	s, err := OpenShard(ShardConfig{Key: ShardKey{"idx", 0}, UUID: "u1", Dir: t.TempDir()})
	if err != nil {
		t.Fatal(err)
	}
	defer s.Close()
	s.mu.Lock()
	defer s.mu.Unlock()
	get := func(k string) (string, bool) {
		t.Helper()
		v, found, _, _, err := sess.on(s.db).Get(k)
		if err != nil {
			t.Fatal(err)
		}
		return string(v), found
	}
	key := func(i int) string { return fmt.Sprintf("zt%02d", i) }

	// committed: zt00..zt09
	if err := s.update(sess, func(tx *storeTx) error {
		for i := range 10 {
			tx.Put(key(i), []byte("v"), 0)
		}
		return nil
	}); err != nil {
		t.Fatal(err)
	}
	err = s.update(sess, func(tx *storeTx) error {
		// read-your-writes, and a delete hides a committed key
		tx.Put("zt50", []byte("new"), 0)
		if v, found, _, _, _ := tx.Get("zt50"); !found || string(v) != "new" {
			return fmt.Errorf("pending put not visible: %q %v", v, found)
		}
		tx.Delete(key(0))
		if _, found, _, _, _ := tx.Get(key(0)); found {
			return errors.New("pending delete not visible")
		}
		// a pending key inside the range, and one past its end
		tx.Put("zt05x", []byte("p"), 0)
		tx.Put("zt07x", []byte("p"), 0)
		// [zt03, zt07]: zt03..zt07 and zt05x; not zt07x, zt08, zt09
		n, _, err := tx.DeleteRange(true, key(3), key(7), true, true)
		if err != nil {
			return err
		}
		if n != 6 {
			return fmt.Errorf("DeleteRange removed %d keys, want 6", n)
		}
		return nil
	})
	if err != nil {
		t.Fatal(err)
	}
	for i, want := range []bool{false, true, true, false, false, false, false, false, true, true} {
		if _, found := get(key(i)); found != want {
			t.Fatalf("%s present %v, want %v", key(i), found, want)
		}
	}
	for k, want := range map[string]bool{"zt05x": false, "zt07x": true, "zt50": true} {
		if _, found := get(k); found != want {
			t.Fatalf("%s present %v, want %v", k, found, want)
		}
	}
	// a failed callback writes nothing
	boom := errors.New("boom")
	if err := s.update(sess, func(tx *storeTx) error {
		tx.Put("zt99", []byte("x"), 0)
		tx.Delete(key(1))
		return boom
	}); !errors.Is(err, boom) {
		t.Fatalf("update error %v", err)
	}
	if _, found := get("zt99"); found {
		t.Fatal("a failed write left a put behind")
	}
	if _, found := get(key(1)); !found {
		t.Fatal("a failed write left a delete behind")
	}
}
