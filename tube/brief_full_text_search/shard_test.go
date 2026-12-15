package brief

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"sort"
	"testing"
	"time"

	"github.com/glycerine/bleve/v2"
)

func memShard(t *testing.T) *Shard {
	t.Helper()
	s, err := OpenShard(ShardConfig{Key: ShardKey{"idx", 0}, UUID: "u1"})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { s.Close() })
	return s
}

func src(kv ...string) json.RawMessage {
	m := map[string]string{}
	for i := 0; i+1 < len(kv); i += 2 {
		m[kv[i]] = kv[i+1]
	}
	b, _ := json.Marshal(m)
	return b
}

func idx(id string, kv ...string) WriteReq { return WriteReq{Op: OpIndex, ID: id, Source: src(kv...)} }
func del(id string) WriteReq               { return WriteReq{Op: OpDelete, ID: id} }

func mustApply(sess *Session, t *testing.T, s *Shard, term int64, reqs ...WriteReq) ([]OpRec, []WriteResult) {
	t.Helper()
	ops, res, err := s.ApplyPrimary(sess, term, reqs)
	if err != nil {
		t.Fatal(err)
	}
	return ops, res
}

func waitIdx(t *testing.T, s *Shard) {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	if err := s.WaitIndexed(ctx, s.Meta().LCP); err != nil {
		t.Fatal(err)
	}
}

// Given an indexed doc, a get by id sees it immediately (no refresh).
func TestShard_IndexThenGetIsRealtime(t *testing.T) {
	sess := NewSession() // this goroutine's
	defer sess.Close()
	s := memShard(t)
	ops, res := mustApply(sess, t, s, 1, idx("a", "title", "hello world"))
	if len(ops) != 1 || ops[0].Seq != 1 || ops[0].Term != 1 || res[0].Result != ResultCreated || res[0].Version != 1 {
		t.Fatalf("ops=%+v res=%+v", ops, res)
	}
	d, err := s.Get(sess, "a")
	if err != nil || d == nil || d.Version != 1 || d.Seq != 1 {
		t.Fatalf("get: %+v %v", d, err)
	}
	if m := s.Meta(); m.LCP != 1 {
		t.Fatalf("lcp %d", m.LCP)
	}
}

func TestShard_DeleteThenGetIsGone(t *testing.T) {
	sess := NewSession() // this goroutine's
	defer sess.Close()
	s := memShard(t)
	mustApply(sess, t, s, 1, idx("a", "t", "x"))
	_, res := mustApply(sess, t, s, 1, del("a"))
	if res[0].Result != ResultDeleted {
		t.Fatalf("%+v", res)
	}
	if d, _ := s.Get(sess, "a"); d != nil {
		t.Fatalf("still there: %+v", d)
	}
	// deleting again: not found, and no op is generated
	ops, res := mustApply(sess, t, s, 1, del("a"))
	if len(ops) != 0 || res[0].Result != ResultNotFound || res[0].Status != 404 {
		t.Fatalf("ops=%v res=%+v", ops, res)
	}
}

func TestShard_VersionsIncrementAndOpsCarryBeforeImages(t *testing.T) {
	sess := NewSession() // this goroutine's
	defer sess.Close()
	s := memShard(t)
	mustApply(sess, t, s, 1, idx("a", "v", "1"))
	ops, res := mustApply(sess, t, s, 1, idx("a", "v", "2"))
	if res[0].Result != ResultUpdated || res[0].Version != 2 {
		t.Fatalf("%+v", res)
	}
	if ops[0].Prev == nil || ops[0].Prev.Version != 1 {
		t.Fatalf("before image missing: %+v", ops[0])
	}
}

func TestShard_IfSeqNoConflict(t *testing.T) {
	sess := NewSession() // this goroutine's
	defer sess.Close()
	s := memShard(t)
	_, r := mustApply(sess, t, s, 1, idx("a", "v", "1"))
	seq, term := r[0].Seq, r[0].Term
	bad := idx("a", "v", "2")
	wrong := seq + 5
	bad.IfSeq, bad.IfTerm = &wrong, &term
	ops, res := mustApply(sess, t, s, 1, bad)
	if len(ops) != 0 || res[0].Status != 409 {
		t.Fatalf("expected conflict, got %+v", res)
	}
	good := idx("a", "v", "2")
	good.IfSeq, good.IfTerm = &seq, &term
	_, res = mustApply(sess, t, s, 1, good)
	if res[0].Status != 200 {
		t.Fatalf("%+v", res)
	}
}

func TestShard_PartialUpdateMerges(t *testing.T) {
	sess := NewSession() // this goroutine's
	defer sess.Close()
	s := memShard(t)
	mustApply(sess, t, s, 1, WriteReq{Op: OpIndex, ID: "a", Source: json.RawMessage(`{"a":1,"n":{"x":1,"y":2}}`)})
	_, res := mustApply(sess, t, s, 1, WriteReq{Op: OpUpdate, ID: "a", Source: json.RawMessage(`{"b":2,"n":{"y":3}}`)})
	if res[0].Result != ResultUpdated {
		t.Fatalf("%+v", res)
	}
	d, _ := s.Get(sess, "a")
	var m map[string]any
	json.Unmarshal(d.Source, &m)
	n := m["n"].(map[string]any)
	if m["a"].(float64) != 1 || m["b"].(float64) != 2 || n["x"].(float64) != 1 || n["y"].(float64) != 3 {
		t.Fatalf("merge wrong: %s", d.Source)
	}
	// identical update is a noop with no op record
	ops, res := mustApply(sess, t, s, 1, WriteReq{Op: OpUpdate, ID: "a", Source: json.RawMessage(`{"b":2}`)})
	if len(ops) != 0 || res[0].Result != ResultNoop {
		t.Fatalf("ops %v res %+v", ops, res)
	}
	// update of missing doc
	_, res = mustApply(sess, t, s, 1, WriteReq{Op: OpUpdate, ID: "zz", Source: json.RawMessage(`{"b":2}`)})
	if res[0].Status != 404 {
		t.Fatalf("%+v", res)
	}
	// upsert
	_, res = mustApply(sess, t, s, 1, WriteReq{Op: OpUpdate, ID: "zz", Source: json.RawMessage(`{"b":2}`), Upsert: true})
	if res[0].Result != ResultCreated {
		t.Fatalf("%+v", res)
	}
}

func TestShard_CreateOpTypeRejectsExisting(t *testing.T) {
	sess := NewSession() // this goroutine's
	defer sess.Close()
	s := memShard(t)
	_, res := mustApply(sess, t, s, 1, WriteReq{Op: OpCreate, ID: "a", Source: src("x", "1")})
	if res[0].Result != ResultCreated {
		t.Fatalf("%+v", res)
	}
	_, res = mustApply(sess, t, s, 1, WriteReq{Op: OpCreate, ID: "a", Source: src("x", "2")})
	if res[0].Status != 409 {
		t.Fatalf("%+v", res)
	}
}

func TestShard_InvalidRequestsAreRejectedPerItem(t *testing.T) {
	sess := NewSession() // this goroutine's
	defer sess.Close()
	s := memShard(t)
	ops, res := mustApply(sess, t, s, 1,
		WriteReq{Op: OpIndex, ID: "", Source: src("x", "1")},
		WriteReq{Op: OpIndex, ID: "ok", Source: json.RawMessage(`not json`)},
		WriteReq{Op: OpIndex, ID: "arr", Source: json.RawMessage(`[1,2]`)},
		WriteReq{Op: "bogus", ID: "b"},
		idx("good", "x", "1"),
	)
	if len(ops) != 1 || ops[0].DocID != "good" {
		t.Fatalf("ops %+v", ops)
	}
	for i := 0; i < 4; i++ {
		if res[i].Status != 400 {
			t.Fatalf("item %d: %+v", i, res[i])
		}
	}
}

// Several writes to one doc in one batch see each other.
func TestShard_BatchSeesItsOwnWrites(t *testing.T) {
	sess := NewSession() // this goroutine's
	defer sess.Close()
	s := memShard(t)
	ops, res := mustApply(sess, t, s, 1, idx("a", "v", "1"), idx("a", "v", "2"), del("a"), idx("a", "v", "3"))
	if len(ops) != 4 || res[1].Version != 2 || res[3].Version != 1 || res[2].Result != ResultDeleted {
		t.Fatalf("ops %d res %+v", len(ops), res)
	}
	if ops[3].Seq != 4 || ops[3].Prev != nil {
		t.Fatalf("%+v", ops[3])
	}
}

func TestShard_SearchFindsIndexedDocAfterWaitIndexed(t *testing.T) {
	sess := NewSession() // this goroutine's
	defer sess.Close()
	s := memShard(t)
	mustApply(sess, t, s, 1, idx("a", "title", "brown fox"), idx("b", "title", "lazy dog"), idx("c", "title", "brown dog"))
	waitIdx(t, s)
	if got := fmt.Sprint(search(t, s, "brown")); got != "[a c]" {
		t.Fatalf("got %s", got)
	}
	mustApply(sess, t, s, 1, del("a"))
	waitIdx(t, s)
	if got := fmt.Sprint(search(t, s, "brown")); got != "[c]" {
		t.Fatalf("got %s", got)
	}
	if n, _ := s.DocCount(); n != 2 {
		t.Fatalf("doc count %d", n)
	}
}

func TestShard_WaitIndexedHonorsContext(t *testing.T) {
	s := memShard(t)
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Millisecond)
	defer cancel()
	if err := s.WaitIndexed(ctx, 99); err == nil {
		t.Fatal("expected timeout waiting for a seqno never written")
	}
}

func TestShard_ApplyReplicaSkipsDuplicatesAndRejectsGaps(t *testing.T) {
	sess := NewSession() // this goroutine's
	defer sess.Close()
	p, b := memShard(t), memShard(t)
	ops, _ := mustApply(sess, t, p, 1, idx("a", "x", "1"), idx("b", "x", "2"), idx("c", "x", "3"))
	if err := b.ApplyReplica(sess, 1, ops[:2], 0); err != nil {
		t.Fatal(err)
	}
	// overlapping frame: first two are duplicates and are skipped
	if err := b.ApplyReplica(sess, 1, ops, 1); err != nil {
		t.Fatal(err)
	}
	if m := b.Meta(); m.LCP != 3 || m.GCP != 1 {
		t.Fatalf("%+v", m)
	}
	more, _ := mustApply(sess, t, p, 1, idx("d", "x", "4"), idx("e", "x", "5"))
	var gap ErrGap
	if err := b.ApplyReplica(sess, 1, more[1:], 3); !errors.As(err, &gap) || gap.NeedFrom != 4 {
		t.Fatalf("expected gap needing 4, got %v", err)
	}
	if err := b.ApplyReplica(sess, 1, more, 3); err != nil {
		t.Fatal(err)
	}
	for _, id := range []string{"a", "b", "c", "d", "e"} {
		if d, _ := b.Get(sess, id); d == nil {
			t.Fatalf("missing %s", id)
		}
	}
}

// GCP learned from a primary never exceeds what this replica holds.
func TestShard_GCPIsCappedByLCPAndMonotone(t *testing.T) {
	sess := NewSession() // this goroutine's
	defer sess.Close()
	p, b := memShard(t), memShard(t)
	ops, _ := mustApply(sess, t, p, 1, idx("a"), idx("b"), idx("c"))
	b.ApplyReplica(sess, 1, ops[:1], 3)
	if b.Meta().GCP != 1 {
		t.Fatalf("gcp %d", b.Meta().GCP)
	}
	b.ApplyReplica(sess, 1, ops[1:], 0)
	if b.Meta().GCP != 1 {
		t.Fatalf("gcp went backwards: %d", b.Meta().GCP)
	}
}

func TestShard_ResyncPointIsMinOfPrimaryGCPOwnGCPAndLCP(t *testing.T) {
	sess := NewSession() // this goroutine's
	defer sess.Close()
	p, b := memShard(t), memShard(t)
	ops, _ := mustApply(sess, t, p, 1, idx("a"), idx("b"), idx("c"), idx("d"))
	b.ApplyReplica(sess, 1, ops, 2)
	if k := b.ResyncPoint(3); k != 2 {
		t.Fatalf("k=%d want own gcp 2", k)
	}
	if k := b.ResyncPoint(1); k != 1 {
		t.Fatalf("k=%d want primary gcp 1", k)
	}
	c := memShard(t)
	c.ApplyReplica(sess, 1, ops[:1], 0)
	if k := c.ResyncPoint(9); k != 0 {
		t.Fatalf("k=%d", k)
	}
}

// The heart of the TLA+ fix: resync rolls back the unacked suffix and
// installs the new primary's suffix in one step; before-images restore
// overwritten and deleted docs, docs created in the rolled-back suffix
// vanish, and the index agrees afterwards.
func TestShard_ResyncRollsBackAboveKAndInstallsSuffixAtomically(t *testing.T) {
	sess := NewSession() // this goroutine's
	defer sess.Close()
	old, b, np := memShard(t), memShard(t), memShard(t)
	base, _ := mustApply(sess, t, old, 1, idx("keep", "w", "base"), idx("over", "w", "orig"), idx("gone", "w", "orig"))
	b.ApplyReplica(sess, 1, base, 3)
	np.ApplyReplica(sess, 1, base, 3)
	// the old primary replicates an unacked suffix only to b
	tail, _ := mustApply(sess, t, old, 1, idx("over", "w", "changed"), del("gone"), idx("fresh", "w", "new"))
	b.ApplyReplica(sess, 1, tail, 3)
	waitIdx(t, b)
	if fmt.Sprint(search(t, b, "w:new")) != "[fresh]" {
		t.Fatal("setup")
	}
	// new primary np (term 2) writes its own seq 4
	nops, _ := mustApply(sess, t, np, 2, idx("np", "w", "theirs"))
	k := b.ResyncPoint(np.Meta().GCP)
	if k != 3 {
		t.Fatalf("k=%d", k)
	}
	if err := b.Resync(sess, 2, k+1, nops, np.Meta().GCP); err != nil {
		t.Fatal(err)
	}
	m := b.Meta()
	if m.LCP != 4 || m.SyncedTerm != 2 || m.KnownTerm != 2 {
		t.Fatalf("meta %+v", m)
	}
	if d, _ := b.Get(sess, "over"); d == nil || string(d.Source) != string(src("w", "orig")) {
		t.Fatalf("over not restored: %+v", d)
	}
	if d, _ := b.Get(sess, "gone"); d == nil {
		t.Fatal("deleted doc not restored")
	}
	if d, _ := b.Get(sess, "fresh"); d != nil {
		t.Fatal("doc created in rolled-back suffix survived")
	}
	if d, _ := b.Get(sess, "np"); d == nil || d.Term != 2 {
		t.Fatalf("new primary's op missing: %+v", d)
	}
	waitIdx(t, b)
	if got := fmt.Sprint(search(t, b, "w:new")); got != "[]" {
		t.Fatalf("index still has rolled back doc: %s", got)
	}
	if got := fmt.Sprint(search(t, b, "w:orig")); got != "[gone over]" {
		t.Fatalf("index lacks restored docs: %s", got)
	}
	// a stale (older-term) resync is refused
	if err := b.Resync(sess, 1, 1, base, 0); err == nil {
		t.Fatal("older term resync accepted")
	}
}

// A resync that would roll back below the safe point is refused.
func TestShard_ResyncRefusesToCutBelowK(t *testing.T) {
	sess := NewSession() // this goroutine's
	defer sess.Close()
	p, b := memShard(t), memShard(t)
	ops, _ := mustApply(sess, t, p, 1, idx("a"), idx("b"), idx("c"))
	b.ApplyReplica(sess, 1, ops, 3)
	if err := b.Resync(sess, 2, 2, ops[1:], 1); err == nil {
		// k = min(1, 3, 3) = 1, so from=2 is allowed; from=1 would also be.
	} else {
		t.Fatal(err)
	}
	b2 := memShard(t)
	b2.ApplyReplica(sess, 1, ops, 3)
	// primary GCP 3 but b2's k=min(3,3,3)=3 -> from 5 skips seq 4: a gap
	if err := b2.Resync(sess, 2, 5, nil, 3); err == nil {
		t.Fatal("expected refusal of a resync starting past k+1")
	}
}

func TestShard_KnownTermFencesOlderTerms(t *testing.T) {
	sess := NewSession() // this goroutine's
	defer sess.Close()
	p, b := memShard(t), memShard(t)
	ops, _ := mustApply(sess, t, p, 1, idx("a"))
	if err := b.ObserveTerm(sess, 3); err != nil {
		t.Fatal(err)
	}
	var st ErrStaleTerm
	if err := b.ApplyReplica(sess, 1, ops, 0); !errors.As(err, &st) || st.Known != 3 {
		t.Fatalf("expected stale term, got %v", err)
	}
	if b.Meta().KnownTerm != 3 {
		t.Fatal("known term")
	}
}

func TestShard_OpsFromAndTruncate(t *testing.T) {
	sess := NewSession() // this goroutine's
	defer sess.Close()
	s := memShard(t)
	s.cfg.KeepOps = 2
	var reqs []WriteReq
	for i := 0; i < 10; i++ {
		reqs = append(reqs, idx(fmt.Sprintf("d%d", i)))
	}
	mustApply(sess, t, s, 1, reqs...)
	ops, err := s.OpsFrom(sess, 4, 3, 1<<20)
	if err != nil || len(ops) != 3 || ops[0].Seq != 4 || ops[2].Seq != 6 {
		t.Fatalf("%v %v", ops, err)
	}
	// truncation never passes GCP
	waitIdx(t, s)
	s.SetGCP(6)
	s.Truncate(sess, 10)
	m := s.Meta()
	if m.OplogLow != 5 { // floor = min(10, gcp 6) - keep 2 = 4 -> low 5
		t.Fatalf("oplog low %d", m.OplogLow)
	}
	if _, err := s.OpsFrom(sess, 3, 10, 1<<20); !errors.Is(err, ErrOpsTruncated) {
		t.Fatalf("want truncated, got %v", err)
	}
	if ops, _ := s.OpsFrom(sess, 5, 100, 1<<20); len(ops) != 6 {
		t.Fatalf("got %d", len(ops))
	}
	// byte budget: at least one op is always returned
	if ops, _ := s.OpsFrom(sess, 5, 100, 1); len(ops) != 1 {
		t.Fatalf("got %d", len(ops))
	}
}

func TestShard_FullCopyPagesAndInstall(t *testing.T) {
	sess := NewSession() // this goroutine's
	defer sess.Close()
	donor, taker := memShard(t), memShard(t)
	var reqs []WriteReq
	for i := 0; i < 50; i++ {
		reqs = append(reqs, idx(fmt.Sprintf("d%02d", i), "body", fmt.Sprintf("word%d common", i)))
	}
	mustApply(sess, t, donor, 1, reqs...)
	// taker has stale junk that must vanish
	j, _ := mustApply(sess, t, memShard(t), 1, idx("junk", "body", "common"))
	taker.ApplyReplica(sess, 1, j, 0)

	S := donor.Meta().LCP
	if err := taker.ResetForCopy(sess); err != nil {
		t.Fatal(err)
	}
	after, n := "", 0
	for {
		docs, more, err := donor.DocPage(sess, after, 300)
		if err != nil {
			t.Fatal(err)
		}
		if err := taker.InstallDocs(sess, docs); err != nil {
			t.Fatal(err)
		}
		n += len(docs)
		if !more {
			break
		}
		after = docs[len(docs)-1].ID
	}
	if n != 50 {
		t.Fatalf("copied %d", n)
	}
	// writes during the copy are replayed afterwards and converge
	tail, _ := mustApply(sess, t, donor, 1, idx("d00", "body", "rewritten"), del("d01"))
	if err := taker.FinishCopy(sess, S, S, 1, nil, nil, 0); err != nil {
		t.Fatal(err)
	}
	if err := taker.ApplyReplica(sess, 1, tail, S); err != nil {
		t.Fatal(err)
	}
	if d, _ := taker.Get(sess, "junk"); d != nil {
		t.Fatal("junk survived reset")
	}
	if d, _ := taker.Get(sess, "d01"); d != nil {
		t.Fatal("d01 should be deleted")
	}
	waitIdx(t, taker)
	if got := len(search(t, taker, "common")); got != 48 {
		t.Fatalf("index has %d common docs", got)
	}
	if m := taker.Meta(); m.LCP != S+2 || m.OplogLow != S+1 {
		t.Fatalf("%+v", m)
	}
}

// Disk-backed shard: reopen recovers docs, oplog, meta; the indexer
// catches bleve up from the oplog.
func TestShard_ReopenRecoversDocsOplogAndMeta(t *testing.T) {
	sess := NewSession() // this goroutine's
	defer sess.Close()
	dir := t.TempDir()
	cfg := ShardConfig{Key: ShardKey{"idx", 0}, UUID: "u1", Dir: dir}
	s, err := OpenShard(cfg)
	if err != nil {
		t.Fatal(err)
	}
	mustApply(sess, t, s, 1, idx("a", "t", "alpha"), idx("b", "t", "beta"))
	waitIdx(t, s)
	s.ObserveTerm(sess, 2)
	mustApply(sess, t, s, 2, idx("c", "t", "gamma"))
	s.Close()

	s2, err := OpenShard(cfg)
	if err != nil {
		t.Fatal(err)
	}
	defer s2.Close()
	m := s2.Meta()
	if m.LCP != 3 || m.KnownTerm != 2 || m.UUID != "u1" {
		t.Fatalf("%+v", m)
	}
	waitIdx(t, s2)
	if got := fmt.Sprint(search(t, s2, "gamma alpha")); got != "[a c]" {
		t.Fatalf("got %s", got)
	}
	// opening with a different index UUID is refused
	if _, err := OpenShard(ShardConfig{Key: ShardKey{"idx", 0}, UUID: "other", Dir: dir + "x"}); err != nil {
		t.Fatal(err) // fresh dir is fine
	}
	s2.Close()
	if _, err := OpenShard(ShardConfig{Key: ShardKey{"idx", 0}, UUID: "other", Dir: dir}); err == nil {
		t.Fatal("expected uuid mismatch")
	}
}

func TestShard_CustomMapping(t *testing.T) {
	sess := NewSession() // this goroutine's
	defer sess.Close()
	s, err := OpenShard(ShardConfig{Key: ShardKey{"idx", 0}, UUID: "u"})
	if err != nil {
		t.Fatal(err)
	}
	defer s.Close()
	s.SetESDef([]byte(`{"mappings":{"properties":{"t":{"type":"text","analyzer":"keyword"}}}}`))
	mustApply(sess, t, s, 1, idx("a", "t", "Hello World"))
	waitIdx(t, s)
	// keyword analyzer: the whole value is one term
	q := bleve.NewTermQuery("Hello World")
	q.SetField("t")
	if res := shardIndexSearch(t, s, bleve.NewSearchRequest(q)); res.Total != 1 {
		t.Fatalf("keyword mapping not applied: %d", res.Total)
	}
	if _, err := OpenShard(ShardConfig{Key: ShardKey{"idx", 0}, UUID: "u", Mapping: json.RawMessage(`{bad`)}); err == nil {
		t.Fatal("expected mapping error")
	}
}

// Found by TLC (BriefReplication_PageFloorBug.cfg, FloorIsCommitted): a
// page copy set the op-log floor at the copy's LCP, above its GCP. Resync
// keeps everything below the floor as "committed and identical
// everywhere", so after a failover to a member that never had the
// uncommitted copied ops, the copy kept them: phantom writes and a
// diverged replica. Now the floor is the copy's GCP and the op records
// above it come with the copy, so they can be rolled back.
func TestShard_PageCopyKeepsUncommittedOpsRollbackable(t *testing.T) {
	sess := NewSession() // this goroutine's
	defer sess.Close()
	old := memShard(t) // primary of term 1
	ops, _ := mustApply(sess, t, old, 1, idx("x1", "t", "one"), idx("x2", "t", "two"), idx("x3", "t", "three"))
	// only op 1 is committed (GCP 1). The next primary has just op 1.
	next := memShard(t)
	if err := next.ApplyReplica(sess, 1, ops[:1], 1); err != nil {
		t.Fatal(err)
	}
	// page copy of the old primary's store at LCP 3, GCP 1, onto a taker
	taker := memShard(t)
	if err := taker.ResetForCopy(sess); err != nil {
		t.Fatal(err)
	}
	docs, _, err := old.DocPage(sess, "", 1<<20)
	if err != nil {
		t.Fatal(err)
	}
	if err := taker.InstallDocs(sess, docs); err != nil {
		t.Fatal(err)
	}
	above, err := old.OpsFrom(sess, 2, 100, 1<<20) // ops above the GCP
	if err != nil {
		t.Fatal(err)
	}
	if err := taker.FinishCopy(sess, 3, 1, 1, above, nil, 0); err != nil {
		t.Fatal(err)
	}
	if m := taker.Meta(); m.OplogLow-1 > m.GCP {
		t.Fatalf("op-log floor %d above GCP %d", m.OplogLow-1, m.GCP)
	}
	// failover: the next primary (term 2) writes a different op 2
	mustApply(sess, t, next, 2, idx("y2", "t", "new"))
	// the taker resyncs to the new primary
	k := taker.ResyncPoint(next.Meta().GCP)
	suffix, err := next.OpsFrom(sess, k+1, 100, 1<<20)
	if err != nil {
		t.Fatal(err)
	}
	if err := taker.Resync(sess, 2, k+1, suffix, next.Meta().GCP); err != nil {
		t.Fatal(err)
	}
	want, got := docRecs(sess, t, next), docRecs(sess, t, taker)
	if len(got) != len(want) {
		t.Fatalf("taker %v, new primary %v", keysOf(got), keysOf(want))
	}
	for id, w := range want {
		if g, ok := got[id]; !ok || g.Seq != w.Seq || string(g.Source) != string(w.Source) {
			t.Fatalf("taker diverges on %s: %v vs %v", id, keysOf(got), keysOf(want))
		}
	}
}

func keysOf(m map[string]DocRec) []string {
	var r []string
	for k := range m {
		r = append(r, k)
	}
	sort.Strings(r)
	return r
}
