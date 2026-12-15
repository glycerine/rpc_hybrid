package brief

import (
	"context"
	"strings"
	"testing"
	"time"

	"github.com/glycerine/yogadb"
)

// A new store records its format; a store of a format newer than this
// binary reads is refused rather than misread.
func TestStoreFormat_RecordedAndNewerRefused(t *testing.T) {
	sess := NewSession() // this goroutine's
	defer sess.Close()
	dir := t.TempDir()
	cfg := ShardConfig{Key: ShardKey{"idx", 0}, UUID: "u1", Dir: dir}
	s, err := OpenShard(cfg)
	if err != nil {
		t.Fatal(err)
	}
	if f := s.Meta().Format; f != maxStoreFormat {
		t.Fatalf("a new store has format %d, want %d", f, maxStoreFormat)
	}
	s.mu.Lock()
	s.meta.Format = maxStoreFormat + 1
	err = s.update(sess, func(tx *storeTx) error { return putMeta(tx, &s.meta) })
	s.mu.Unlock()
	if err != nil {
		t.Fatal(err)
	}
	s.Close()
	if s, err := OpenShard(cfg); err == nil || !strings.Contains(err.Error(), "format") {
		if s != nil {
			s.Close()
		}
		t.Fatalf("opening a store of a newer format: %v", err)
	}
}

// With StoreFormat storeFormatInline a shard writes records a binary from
// before store-once reads: every doc and op carries its source, and no
// source is stored apart.
func TestStoreFormat_InlineWritesOldRecords(t *testing.T) {
	sess := NewSession() // this goroutine's
	defer sess.Close()
	s, err := OpenShard(ShardConfig{Key: ShardKey{"idx", 0}, UUID: "u1", Dir: t.TempDir(), StoreFormat: storeFormatInline})
	if err != nil {
		t.Fatal(err)
	}
	defer s.Close()
	mustApply(sess, t, s, 1, idx("a", "t", "one"))
	mustApply(sess, t, s, 1, idx("a", "t", "two"))
	mustApply(sess, t, s, 1, idx("b", "t", "three"))
	err = sess.on(s.db).View(func(ro *yogadb.ReadOnlyTx) error {
		ro.Ascend("", func(k string, v []byte, _ uint64, _ yogadb.HLC) bool {
			switch {
			case strings.HasPrefix(k, "v/"):
				t.Errorf("source stored apart: %s", k)
			case strings.HasPrefix(k, "d/"):
				var d DocRec
				if err := unmarshalMsg(v, &d); err != nil || len(d.Source) == 0 {
					t.Errorf("%s: no inline source (%v)", k, err)
				}
			case strings.HasPrefix(k, "o/"):
				var op OpRec
				if err := unmarshalMsg(v, &op); err != nil || op.Kind == KindIndex && len(op.Source) == 0 {
					t.Errorf("%s: no inline source (%v)", k, err)
				}
				if op.Prev != nil && len(op.Prev.Source) == 0 {
					t.Errorf("%s: before-image without its source", k)
				}
			}
			return true
		})
		return nil
	})
	if err != nil {
		t.Fatal(err)
	}
	if d, err := s.Get(sess, "a"); err != nil || d == nil || !strings.Contains(string(d.Source), "two") {
		t.Fatalf("get a: %v %v", err, d)
	}
}

// A file copy to a taker that cannot read the giver's store format (an
// older binary) is made by pages instead, which carry sources inline.
func TestStoreFormat_OldTakerGetsPageCopy(t *testing.T) {
	sess := NewSession() // this goroutine's
	defer sess.Close()
	testTakerMaxFormat.Store(storeFormatInline)
	defer testTakerMaxFormat.Store(0)
	c := newTCPCluster(t, filecopyTiming(), PlannerConfig{R: 3, DelayedReplacement: 200 * time.Millisecond}, "a", "b", "c")
	ctx, cancel := context.WithTimeout(bg, 60*time.Second)
	defer cancel()
	if err := c.node("a").CreateIndex(ctx, IndexSpec{Name: "fc", Shards: 1}); err != nil {
		t.Fatal(err)
	}
	c.bulk(c.node("a"), "fc", 0, 200, "alpha")
	c.waitFor(30*time.Second, "the primary's op log truncated", func() bool {
		for _, id := range []string{"a", "b", "c"} {
			if st, ok := primaryStatus(c.node(id)); ok {
				return st.OplogLow > 1
			}
		}
		return false
	})
	c.start("d", "r2")
	c.stop("c")
	c.waitFor(60*time.Second, "d replaces c and is in sync", func() bool {
		st := c.node("a").Status(bg)
		if len(st.Copysets) != 1 || !st.Copysets[0].HasMember("d") {
			return false
		}
		cfg := st.Copysets[0].Shards["fc/0"]
		return cfg != nil && len(cfg.InSync) == 3
	})
	var files, pages uint64
	for _, id := range []string{"a", "b", "d"} {
		for _, st := range c.node(id).LocalStatus() {
			if st.Shard == "fc/0" {
				files += st.FileCopies
				pages += st.PageCopies
			}
		}
	}
	if files != 0 || pages == 0 {
		t.Fatalf("an old taker got %d file copies, %d page copies", files, pages)
	}
	if got := docRecs(sess, t, c.node("d").local(ShardKey{"fc", 0}).sh); len(got) != 200 {
		t.Fatalf("d has %d docs", len(got))
	}
}
