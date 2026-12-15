package brief

import (
	"bytes"
	"fmt"
	"path/filepath"
	"reflect"
	"sync"
	"sync/atomic"
	"testing"

	"github.com/glycerine/yogadb"
)

// The rules of requests.go, on one shard: tla/BriefRequestIds.tla has a
// switch for each, and a trace of what goes wrong without it.

const (
	clientA = "client-aaaaaaaaaaaaaaaaa"
	clientB = "client-bbbbbbbbbbbbbbbbb"
)

// named applies reqs on s as one request of client: serials first and
// up, with the client's floor and the request's token.
func named(sess *Session, t *testing.T, s *Shard, term int64, client string, first, floor, since uint64, reqs ...WriteReq) (*writeBatch, []OpRec) {
	t.Helper()
	for i := range reqs {
		reqs[i].Serial = first + uint64(i)
	}
	b := &writeBatch{client: client, floor: floor, since: since, uuid: s.Meta().UUID, reqs: reqs}
	ops, err := s.ApplyBatches(sess, term, []*writeBatch{b})
	if err != nil {
		t.Fatal(err)
	}
	return b, ops
}

func create(id string, kv ...string) WriteReq {
	return WriteReq{Op: OpCreate, ID: id, Source: src(kv...)}
}

// hasName: the shard keeps the name of client's write serial, in the
// record of whatever request it came in.
func hasName(sess *Session, t *testing.T, s *Shard, client string, serial uint64) bool {
	t.Helper()
	found := false
	var err error
	sess.on(s.db).View(func(tx *yogadb.ReadOnlyTx) error {
		tx.AscendRange("q/"+client+"/", "q/"+client+"0", func(k string, v []byte, _ uint64, _ yogadb.HLC) bool {
			var items []nameItem
			if items, err = parseItems(v); err != nil {
				return false
			}
			for _, it := range items {
				found = found || it.serial == serial
			}
			return true
		})
		return nil
	})
	if err != nil {
		t.Fatal(err)
	}
	return found
}

// nameRecords: how many records the shard keeps of client's requests.
func nameRecords(sess *Session, s *Shard, client string) int {
	n := 0
	sess.on(s.db).View(func(tx *yogadb.ReadOnlyTx) error {
		tx.AscendRange("q/"+client+"/", "q/"+client+"0", func(string, []byte, uint64, yogadb.HLC) bool {
			n++
			return true
		})
		return nil
	})
	return n
}

// A write whose name the shard has kept is not applied a second time,
// and its answer is the one it got.
func TestNames_SecondTryIsAnsweredNotApplied(t *testing.T) {
	sess := NewSession() // this goroutine's
	defer sess.Close()
	s := memShard(t)
	b1, ops := named(sess, t, s, 1, clientA, 1, 1, 0, create("a", "v", "1"), WriteReq{Op: OpIndex, ID: "b", Source: src("v", "1")})
	if len(ops) != 2 || b1.res[0].Status != 201 || b1.res[1].Status != 201 {
		t.Fatalf("first try: %d ops, %+v", len(ops), b1.res)
	}
	n0, ok0 := ops[0].name()
	n1, ok1 := ops[1].name()
	if !ok0 || !ok1 || string(n0.client) != clientA || n0.serial != 1 || n1.serial != 2 || n0.base != 1 || n1.base != 1 {
		t.Fatalf("the ops do not carry their names: %+v %+v", n0, n1)
	}
	if n := nameRecords(sess, s, clientA); n != 1 {
		t.Fatalf("%d records for one request of two writes; want 1", n)
	}
	// another client's write to b in between
	mustApply(sess, t, s, 1, WriteReq{Op: OpIndex, ID: "b", Source: src("v", "2")})
	b2, ops := named(sess, t, s, 1, clientA, 1, 1, 0, create("a", "v", "1"), WriteReq{Op: OpIndex, ID: "b", Source: src("v", "1")})
	if len(ops) != 0 || s.Meta().LCP != 3 {
		t.Fatalf("the second try was applied: %d ops, LCP %d", len(ops), s.Meta().LCP)
	}
	if !reflect.DeepEqual(b1.res, b2.res) {
		t.Fatalf("the second try's answer %+v is not the first's %+v", b2.res, b1.res)
	}
	if d, _ := s.Get(sess, "b"); d == nil || d.Version != 2 || string(d.Source) != string(src("v", "2")) {
		t.Fatalf("the other client's write did not stay: %+v", d)
	}
	// a delete answers "deleted" the second time too
	b3, _ := named(sess, t, s, 1, clientA, 3, 3, 0, del("a"))
	b4, ops := named(sess, t, s, 1, clientA, 3, 3, 0, del("a"))
	if b3.res[0].Result != ResultDeleted || len(ops) != 0 || !reflect.DeepEqual(b3.res, b4.res) {
		t.Fatalf("delete: first %+v, second %+v (%d ops)", b3.res, b4.res, len(ops))
	}
}

// A backup keeps the names of the ops it takes: as the next primary it
// answers a second try from them.
func TestNames_BackupKeepsTheNamesOfTheOpsItTakes(t *testing.T) {
	sess := NewSession() // this goroutine's
	defer sess.Close()
	p, bk := memShard(t), memShard(t)
	b1, ops := named(sess, t, p, 1, clientA, 7, 7, 0, create("a", "v", "1"))
	if err := bk.ApplyReplica(sess, 1, ops, 0); err != nil {
		t.Fatal(err)
	}
	b2, ops := named(sess, t, bk, 2, clientA, 7, 7, 0, create("a", "v", "1"))
	if len(ops) != 0 || !reflect.DeepEqual(b1.res, b2.res) {
		t.Fatalf("the next primary applied the write again, or answers otherwise: %d ops, %+v, want %+v", len(ops), b2.res, b1.res)
	}
}

// A backup's stored floor may be above its primary's: it came with an
// op the backup rolled back, and a floor is not rolled back. The
// primary then lets a stray try through that the backup would have
// refused. The backup takes the op and keeps its name, and the next
// floor drops that name with the others under it.
func TestNames_FloorDropsANameUnderTheStoredFloor(t *testing.T) {
	sess := NewSession() // this goroutine's
	defer sess.Close()
	bk := memShard(t)
	// term 1: an op with floor 10, which the next primary does not have
	_, ops := named(sess, t, bk, 1, clientA, 10, 10, 0, create("a", "v", "1"))
	if len(ops) != 1 {
		t.Fatal("premise")
	}
	if err := bk.Resync(sess, 2, 1, nil, 0); err != nil {
		t.Fatal(err)
	}
	// term 2: the primary, whose floor for the client is 0, took a stray
	// try of serial 7, and then a write with floor 12
	stray := OpRec{Seq: 1, Term: 2, Kind: KindIndex, DocID: "s", Version: 1, Source: src("v", "1"), Name: packName(clientA, 7, 7, 7)}
	if err := bk.ApplyReplica(sess, 2, []OpRec{stray}, 0); err != nil {
		t.Fatal(err)
	}
	if !hasName(sess, t, bk, clientA, 7) {
		t.Fatal("the backup did not keep the name of an op it took")
	}
	next := OpRec{Seq: 2, Term: 2, Kind: KindIndex, DocID: "n", Version: 1, Source: src("v", "1"), Name: packName(clientA, 12, 12, 12)}
	if err := bk.ApplyReplica(sess, 2, []OpRec{next}, 0); err != nil {
		t.Fatal(err)
	}
	if hasName(sess, t, bk, clientA, 7) || !hasName(sess, t, bk, clientA, 12) {
		t.Fatalf("after floor 12: name of serial 7 kept %v (want dropped), of serial 12 kept %v (want kept)", hasName(sess, t, bk, clientA, 7), hasName(sess, t, bk, clientA, 12))
	}
}

// A backup takes the ops of one request in several frames, and keeps
// the names each frame brought in a record of its own. As the next
// primary it answers the whole request from them; and when it rolls
// back into the middle of a frame, it keeps the names up to there.
func TestNames_RequestTakenInSeveralFrames(t *testing.T) {
	sess := NewSession() // this goroutine's
	defer sess.Close()
	p, bk := memShard(t), memShard(t)
	reqs := make([]WriteReq, 6)
	for i := range reqs {
		reqs[i] = create(fmt.Sprintf("d%d", i), "v", "1")
	}
	b1, ops := named(sess, t, p, 1, clientA, 1, 1, 0, reqs...)
	for i := 0; i < 6; i += 2 {
		if err := bk.ApplyReplica(sess, 1, ops[i:i+2], 0); err != nil {
			t.Fatal(err)
		}
	}
	if n := nameRecords(sess, bk, clientA); n != 3 {
		t.Fatalf("%d records for a request taken in three frames; want 3", n)
	}
	b2, again := named(sess, t, bk, 2, clientA, 1, 1, 0, reqs...)
	if b2.stale || len(again) != 0 || !reflect.DeepEqual(b1.res, b2.res) {
		t.Fatalf("second try on the backup: stale %v, %d ops, %+v; want no op and the first answers", b2.stale, len(again), b2.res)
	}
	// the term-3 primary has the first three ops only
	bk.SetGCP(3)
	if err := bk.Resync(sess, 3, 4, nil, 3); err != nil {
		t.Fatal(err)
	}
	for serial := uint64(1); serial <= 6; serial++ {
		if kept := hasName(sess, t, bk, clientA, serial); kept != (serial <= 3) {
			t.Fatalf("after rolling back above seq 3: name of serial %d kept %v", serial, kept)
		}
	}
	if n := nameRecords(sess, bk, clientA); n != 2 {
		t.Fatalf("%d records after the rollback; want 2: the third frame's is gone", n)
	}
	b3, again := named(sess, t, bk, 4, clientA, 1, 1, 0, reqs...)
	if b3.stale || len(again) != 3 || again[0].DocID != "d3" {
		t.Fatalf("third try: stale %v, ops %d; want the three rolled-back writes applied", b3.stale, len(again))
	}
	for i := 0; i < 3; i++ {
		if !reflect.DeepEqual(b3.res[i], b1.res[i]) {
			t.Fatalf("answer %d: %+v; want the first, %+v", i, b3.res[i], b1.res[i])
		}
	}
}

// An op that is rolled back takes its name with it: the write was not
// acknowledged, and it is new to the next primary's log.
func TestNames_NameGoesWithItsRolledBackOp(t *testing.T) {
	sess := NewSession() // this goroutine's
	defer sess.Close()
	s := memShard(t)
	named(sess, t, s, 1, clientA, 1, 1, 0, create("a", "v", "1"))
	if err := s.Resync(sess, 2, 1, nil, 0); err != nil { // the term-2 primary has no op
		t.Fatal(err)
	}
	if d, _ := s.Get(sess, "a"); d != nil || hasName(sess, t, s, clientA, 1) {
		t.Fatalf("after the rollback: doc %v, name kept %v", d, hasName(sess, t, s, clientA, 1))
	}
	b, ops := named(sess, t, s, 3, clientA, 1, 1, 0, create("a", "v", "1"))
	if len(ops) != 1 || b.res[0].Status != 201 {
		t.Fatalf("the write was rolled back, and sent again it is not applied: %d ops, %+v", len(ops), b.res)
	}
}

// A request of two writes, of which the second is rolled back: the
// replica keeps the name of the first only. A second try of the request
// that it cannot vouch for is refused whole; one that it can gets the
// first write's answer, and its second write applied.
func TestNames_HalfARequestRolledBack(t *testing.T) {
	sess := NewSession() // this goroutine's
	defer sess.Close()
	s := memShard(t)
	b1, ops := named(sess, t, s, 1, clientA, 1, 1, 0, create("a", "v", "1"), create("b", "v", "1"))
	if len(ops) != 2 {
		t.Fatal("premise")
	}
	s.SetGCP(1)                                          // the first op is committed
	if err := s.Resync(sess, 2, 2, nil, 1); err != nil { // the term-2 primary has the first op only
		t.Fatal(err)
	}
	if !hasName(sess, t, s, clientA, 1) || hasName(sess, t, s, clientA, 2) {
		t.Fatalf("names kept: serial 1 %v (want kept), serial 2 %v (want dropped)", hasName(sess, t, s, clientA, 1), hasName(sess, t, s, clientA, 2))
	}
	// a token of another incarnation: the replica cannot tell for b
	b := &writeBatch{client: clientA, floor: 1, uuid: "u0", reqs: []WriteReq{create("a", "v", "1"), create("b", "v", "1")}}
	b.reqs[0].Serial, b.reqs[1].Serial = 1, 2
	ops, err := s.ApplyBatches(sess, 3, []*writeBatch{b})
	if err != nil || !b.stale || len(ops) != 0 {
		t.Fatalf("stale %v, %d ops, %v; want the request refused whole", b.stale, len(ops), err)
	}
	if d, _ := s.Get(sess, "b"); d != nil {
		t.Fatal("a write of a refused request was applied")
	}
	b2, ops := named(sess, t, s, 3, clientA, 1, 1, 0, create("a", "v", "1"), create("b", "v", "1"))
	if b2.stale || len(ops) != 1 || ops[0].DocID != "b" {
		t.Fatalf("stale %v, ops %+v; want one op, for b", b2.stale, ops)
	}
	if !reflect.DeepEqual(b2.res[0], b1.res[0]) || b2.res[1].Status != 201 {
		t.Fatalf("answers %+v; want the first write's first answer %+v, and b created", b2.res, b1.res[0])
	}
	// the two names were kept by two transactions, in a record each: a
	// third try finds both
	if n := nameRecords(sess, s, clientA); n != 2 || !hasName(sess, t, s, clientA, 2) {
		t.Fatalf("%d records, name of serial 2 kept %v; want 2, true", n, hasName(sess, t, s, clientA, 2))
	}
	b3, ops := named(sess, t, s, 3, clientA, 1, 1, 0, create("a", "v", "1"), create("b", "v", "1"))
	if b3.stale || len(ops) != 0 || !reflect.DeepEqual(b3.res, b2.res) {
		t.Fatalf("third try: stale %v, %d ops, %+v; want no op and the answers %+v", b3.stale, len(ops), b3.res, b2.res)
	}
	// and the next request's floor drops both records
	named(sess, t, s, 3, clientA, 3, 3, 0, create("c", "v", "1"))
	if n := nameRecords(sess, s, clientA); n != 1 || hasName(sess, t, s, clientA, 1) || hasName(sess, t, s, clientA, 2) {
		t.Fatalf("after the next request's floor: %d records, serial 1 kept %v, serial 2 kept %v; want 1, false, false",
			n, hasName(sess, t, s, clientA, 1), hasName(sess, t, s, clientA, 2))
	}
}

// The writes of a named request are numbered from its first serial,
// one by one: the request's names are kept under that serial.
func TestNames_SerialsOfARequestAreConsecutive(t *testing.T) {
	sess := NewSession() // this goroutine's
	defer sess.Close()
	s := memShard(t)
	b := &writeBatch{client: clientA, uuid: "u1", reqs: []WriteReq{create("a", "v", "1"), create("b", "v", "1")}}
	b.reqs[0].Serial, b.reqs[1].Serial = 1, 3
	ops, err := s.ApplyBatches(sess, 1, []*writeBatch{b})
	if err != nil || len(ops) != 0 || b.res[0].Status != 400 || b.res[1].Status != 400 {
		t.Fatalf("%d ops, %+v, %v; want both refused as bad requests", len(ops), b.res, err)
	}
}

// A request of many writes costs one record where it is applied in one
// transaction, and the next request's floor removes it.
func TestNames_OneRecordPerRequest(t *testing.T) {
	sess := NewSession() // this goroutine's
	defer sess.Close()
	s := memShard(t)
	reqs := make([]WriteReq, 500)
	for i := range reqs {
		reqs[i] = create(fmt.Sprintf("d%d", i), "v", "1")
	}
	named(sess, t, s, 1, clientA, 1, 1, 0, reqs...)
	if n := nameRecords(sess, s, clientA); n != 1 || !hasName(sess, t, s, clientA, 500) {
		t.Fatalf("%d records for a request of 500 writes, last name kept %v; want 1, true", n, hasName(sess, t, s, clientA, 500))
	}
	named(sess, t, s, 1, clientA, 501, 501, 0, create("x", "v", "1"))
	if n := nameRecords(sess, s, clientA); n != 1 || hasName(sess, t, s, clientA, 500) || !hasName(sess, t, s, clientA, 501) {
		t.Fatalf("after the next request, with its floor: %d records, serial 500 kept %v, serial 501 kept %v", n, hasName(sess, t, s, clientA, 500), hasName(sess, t, s, clientA, 501))
	}
}

// Two requests of one client in one commit, the second with a floor
// over the first: a backup's frame, or a primary's group commit of a
// request its coordinator gave up on and the next one. The first
// request's names do not outlive the commit.
func TestNames_FloorOverARequestOfTheSameCommit(t *testing.T) {
	sess := NewSession() // this goroutine's
	defer sess.Close()
	s := memShard(t)
	b1 := &writeBatch{client: clientA, floor: 1, uuid: "u1", reqs: []WriteReq{create("a", "v", "1")}}
	b1.reqs[0].Serial = 1
	b2 := &writeBatch{client: clientA, floor: 2, uuid: "u1", reqs: []WriteReq{create("b", "v", "1")}}
	b2.reqs[0].Serial = 2
	ops, err := s.ApplyBatches(sess, 1, []*writeBatch{b1, b2})
	if err != nil || len(ops) != 2 {
		t.Fatalf("%d ops, %v", len(ops), err)
	}
	if hasName(sess, t, s, clientA, 1) || !hasName(sess, t, s, clientA, 2) || nameRecords(sess, s, clientA) != 1 {
		t.Fatalf("serial 1 kept %v (want dropped), serial 2 kept %v (want kept), %d records (want 1)",
			hasName(sess, t, s, clientA, 1), hasName(sess, t, s, clientA, 2), nameRecords(sess, s, clientA))
	}
	// and the other way: the second try of a request in the commit that
	// applied it is answered from the name the first left
	b3 := &writeBatch{client: clientA, floor: 3, uuid: "u1", reqs: []WriteReq{create("c", "v", "1")}}
	b3.reqs[0].Serial = 3
	b4 := &writeBatch{client: clientA, floor: 3, uuid: "u1", reqs: []WriteReq{create("c", "v", "1")}}
	b4.reqs[0].Serial = 3
	ops, err = s.ApplyBatches(sess, 1, []*writeBatch{b3, b4})
	if err != nil || len(ops) != 1 || !reflect.DeepEqual(b3.res, b4.res) || b4.res[0].Status != 201 {
		t.Fatalf("two tries in one commit: %d ops, %+v and %+v, %v; want one op and the same answer", len(ops), b3.res, b4.res, err)
	}
}

// The floor: the client is done with the serials under it. Their names
// go, and a stray try of one of them is refused, with all that came in
// its request.
func TestNames_FloorDropsNamesAndRefusesAStrayTry(t *testing.T) {
	sess := NewSession() // this goroutine's
	defer sess.Close()
	s := memShard(t)
	named(sess, t, s, 1, clientA, 1, 1, 0, create("a", "v", "1"))
	named(sess, t, s, 1, clientA, 2, 2, 0, create("b", "v", "1")) // done with serial 1
	if hasName(sess, t, s, clientA, 1) || !hasName(sess, t, s, clientA, 2) {
		t.Fatalf("names kept: serial 1 %v (want dropped), serial 2 %v (want kept)", hasName(sess, t, s, clientA, 1), hasName(sess, t, s, clientA, 2))
	}
	mustApply(sess, t, s, 1, del("a")) // so that a second apply of serial 1 would show
	b, ops := named(sess, t, s, 1, clientA, 1, 1, 0, create("a", "v", "1"))
	if !b.stale || len(ops) != 0 {
		t.Fatalf("a stray try of a serial under the floor: stale %v, %d ops; want refused", b.stale, len(ops))
	}
	if d, _ := s.Get(sess, "a"); d != nil {
		t.Fatal("a write of a refused request was applied")
	}
	// serial 2 is still answered
	b, ops = named(sess, t, s, 1, clientA, 2, 2, 0, create("b", "v", "1"))
	if b.stale || len(ops) != 0 || b.res[0].Status != 201 {
		t.Fatalf("second try of serial 2: stale %v, %d ops, %+v", b.stale, len(ops), b.res)
	}
}

// A client that stopped is forgotten once its last op is KeepWriterOps
// behind the GCP. A try of one of its writes is then refused by its
// token, which is from before the shard forgot; a write with a token
// from after is taken.
func TestNames_ForgottenClientIsRefusedByItsToken(t *testing.T) {
	sess := NewSession() // this goroutine's
	defer sess.Close()
	s, err := OpenShard(ShardConfig{Key: ShardKey{"idx", 0}, UUID: "u1", KeepWriterOps: 2})
	if err != nil {
		t.Fatal(err)
	}
	defer s.Close()
	named(sess, t, s, 1, clientA, 1, 1, 0, create("a", "v", "1"))
	for i := 0; i < 9; i++ {
		mustApply(sess, t, s, 1, WriteReq{Op: OpIndex, ID: "x", Source: src("v", "1")})
	}
	s.SetGCP(10)
	if err := s.Truncate(sess, 10); err != nil {
		t.Fatal(err)
	}
	if low := s.Meta().ReqLow; low != 8 || hasName(sess, t, s, clientA, 1) {
		t.Fatalf("ReqLow %d (want 8), name of the forgotten client kept: %v", low, hasName(sess, t, s, clientA, 1))
	}
	if _, found, _, _, err := sess.on(s.db).Get(writerKey(clientA)); err != nil || found {
		t.Fatalf("the forgotten client's record is still there (%v)", err)
	}
	mustApply(sess, t, s, 1, del("a")) // so that a second apply would show
	b, ops := named(sess, t, s, 1, clientA, 1, 1, 0, create("a", "v", "1"))
	if !b.stale || len(ops) != 0 {
		t.Fatalf("a try of a forgotten client's write, with its old token: stale %v, %d ops; want refused", b.stale, len(ops))
	}
	// one position under ReqLow-1 is too old, ReqLow-1 is not
	if b, _ := named(sess, t, s, 1, clientB, 1, 1, 6, create("b", "v", "1")); !b.stale {
		t.Fatal("a token under ReqLow-1 was taken")
	}
	if b, ops := named(sess, t, s, 1, clientB, 2, 2, 7, create("b", "v", "1")); b.stale || len(ops) != 1 {
		t.Fatalf("a token at ReqLow-1 was refused: stale %v, %d ops", b.stale, len(ops))
	}
	// a token of another incarnation of the shard says nothing here
	b = &writeBatch{client: clientB, floor: 3, since: 100, uuid: "u0", reqs: []WriteReq{create("c", "v", "1")}}
	b.reqs[0].Serial = 3
	if ops, err := s.ApplyBatches(sess, 1, []*writeBatch{b}); err != nil || !b.stale || len(ops) != 0 {
		t.Fatalf("a token of another incarnation: stale %v, %d ops, %v", b.stale, len(ops), err)
	}
}

// pageCopy fills tk with g's documents as a copy by pages does, ending
// at g's LCP: with g's names if withNames, as a giver sends them.
func pageCopy(sess *Session, t *testing.T, g, tk *Shard, withNames bool) {
	t.Helper()
	if err := tk.ResetForCopy(sess); err != nil {
		t.Fatal(err)
	}
	gcp := g.Meta().GCP
	docs, _, err := g.DocPage(sess, "", 1<<20)
	if err != nil {
		t.Fatal(err)
	}
	if err := tk.InstallDocs(sess, docs); err != nil {
		t.Fatal(err)
	}
	lcp, reqLow, names, err := g.Names(sess)
	if err != nil {
		t.Fatal(err)
	}
	var above []OpRec
	if lcp > gcp {
		if above, err = g.OpsFrom(sess, gcp+1, int(lcp-gcp), 1<<20); err != nil {
			t.Fatal(err)
		}
	}
	if !withNames {
		names, reqLow = nil, 0
	}
	if err := tk.FinishCopy(sess, lcp, gcp, 1, above, names, reqLow); err != nil {
		t.Fatal(err)
	}
}

// A copy by pages ends with the giver's names: the taker answers a
// second try of a write below the copy's start as the giver would, and
// vouches for a write with an old token as the giver does. An op above
// the GCP has its name once, and loses it when it is rolled back.
func TestNames_CopyByPagesBringsTheNames(t *testing.T) {
	sess := NewSession() // this goroutine's
	defer sess.Close()
	g, tk := memShard(t), memShard(t)
	a1, _ := named(sess, t, g, 1, clientA, 1, 1, 0, create("a", "v", "1"))
	g.SetGCP(1)
	named(sess, t, g, 1, clientB, 1, 1, 0, create("b", "v", "1"), create("b2", "v", "1")) // above the GCP
	pageCopy(sess, t, g, tk, true)
	if low, want := tk.Meta().ReqLow, max(g.Meta().ReqLow, 1); low != want {
		t.Fatalf("ReqLow %d after a copy with the giver's names; want the giver's, %d", low, want)
	}
	_, _, gave, err := g.Names(sess)
	if err != nil {
		t.Fatal(err)
	}
	if _, _, took, err := tk.Names(sess); err != nil || !bytes.Equal(took, gave) {
		t.Fatalf("the taker keeps other names than the giver (%v): the names of the ops above the GCP came with the copy, and are not kept again with the ops", err)
	}
	mustApply(sess, t, tk, 2, del("a")) // so that a second apply would show
	a2, ops := named(sess, t, tk, 2, clientA, 1, 1, 0, create("a", "v", "1"))
	if a2.stale || len(ops) != 0 || !reflect.DeepEqual(a2.res, a1.res) {
		t.Fatalf("second try of the write below the copy's start: stale %v, %d ops, %+v; want the first answer %+v", a2.stale, len(ops), a2.res, a1.res)
	}
	// a write that was never applied, with a token from before the copy
	if b, ops := named(sess, t, tk, 2, clientA, 2, 1, 0, create("c", "v", "1")); b.stale || len(ops) != 1 {
		t.Fatalf("a new write with a token from before the copy: stale %v, %d ops; the giver would take it", b.stale, len(ops))
	}
	// the ops above the GCP are rolled back: their names go with them
	if err := tk.Resync(sess, 3, 2, nil, 1); err != nil {
		t.Fatal(err)
	}
	if hasName(sess, t, tk, clientB, 1) || hasName(sess, t, tk, clientB, 2) {
		t.Fatal("the ops above the GCP were rolled back and their names are kept")
	}
	if !hasName(sess, t, tk, clientA, 1) {
		t.Fatal("the name of the committed write went with the rollback")
	}
}

// What a giver forgot, its taker has forgotten: the taker's ReqLow is
// the giver's, and a floor the giver stored refuses a stray try on the
// taker too.
func TestNames_CopyByPagesBringsWhatTheGiverForgot(t *testing.T) {
	sess := NewSession() // this goroutine's
	defer sess.Close()
	g, err := OpenShard(ShardConfig{Key: ShardKey{"idx", 0}, UUID: "u1", KeepWriterOps: 2})
	if err != nil {
		t.Fatal(err)
	}
	defer g.Close()
	tk := memShard(t)
	named(sess, t, g, 1, clientA, 1, 1, 0, create("a", "v", "1"))
	for i := 0; i < 9; i++ {
		mustApply(sess, t, g, 1, WriteReq{Op: OpIndex, ID: "x", Source: src("v", "1")})
	}
	g.SetGCP(10)
	if err := g.Truncate(sess, 10); err != nil {
		t.Fatal(err)
	}
	named(sess, t, g, 1, clientB, 1, 1, 10, create("b", "v", "1"))
	named(sess, t, g, 1, clientB, 2, 2, 10, create("b2", "v", "1")) // floor 2: done with serial 1
	g.SetGCP(12)
	if low := g.Meta().ReqLow; low != 8 {
		t.Fatalf("premise: the giver's ReqLow is %d; want 8", low)
	}
	pageCopy(sess, t, g, tk, true)
	if low := tk.Meta().ReqLow; low != 8 {
		t.Fatalf("ReqLow %d on the taker; want the giver's 8", low)
	}
	mustApply(sess, t, tk, 2, del("a"), del("b"))
	if b, ops := named(sess, t, tk, 2, clientA, 1, 1, 0, create("a", "v", "1")); !b.stale || len(ops) != 0 {
		t.Fatalf("a try of a client the giver forgot, with its old token: stale %v, %d ops; want refused", b.stale, len(ops))
	}
	if b, ops := named(sess, t, tk, 2, clientB, 1, 1, 10, create("b", "v", "1")); !b.stale || len(ops) != 0 {
		t.Fatalf("a stray try under the floor the giver stored: stale %v, %d ops; want refused", b.stale, len(ops))
	}
}

// A copy by pages that brings no names (ReqLow 0 in its end): the taker
// has the names of the ops above the giver's GCP only, and refuses a
// write whose token is from before the copy's start.
func TestNames_CopyByPagesWithoutNamesForgetsBelowItsStart(t *testing.T) {
	sess := NewSession() // this goroutine's
	defer sess.Close()
	g, tk := memShard(t), memShard(t)
	named(sess, t, g, 1, clientA, 1, 1, 0, create("a", "v", "1"))
	g.SetGCP(1)
	named(sess, t, g, 1, clientB, 1, 1, 0, create("b", "v", "1")) // above the GCP
	pageCopy(sess, t, g, tk, false)
	if low := tk.Meta().ReqLow; low != 2 {
		t.Fatalf("ReqLow %d after a copy that began at GCP 1; want 2", low)
	}
	mustApply(sess, t, tk, 2, del("a")) // so that a second apply would show
	if b, ops := named(sess, t, tk, 2, clientA, 1, 1, 0, create("a", "v", "1")); !b.stale || len(ops) != 0 {
		t.Fatalf("the taker has no name of the write below the copy's start, and took it for new: stale %v, %d ops", b.stale, len(ops))
	}
	// the op above the GCP came with its name
	if b, ops := named(sess, t, tk, 2, clientB, 1, 1, 0, create("b", "v", "1")); b.stale || len(ops) != 0 || b.res[0].Status != 201 {
		t.Fatalf("second try of the write above the GCP: stale %v, %d ops, %+v", b.stale, len(ops), b.res)
	}
	// a write with a token from the copy's start on is taken
	if b, ops := named(sess, t, tk, 2, clientA, 2, 2, 1, create("c", "v", "1")); b.stale || len(ops) != 1 {
		t.Fatalf("a write with a token at the copy's start: stale %v, %d ops", b.stale, len(ops))
	}
}

// A copy by files brings the store, and the names in it.
func TestNames_CopyByFilesBringsTheNames(t *testing.T) {
	sess := NewSession() // this goroutine's
	defer sess.Close()
	t.Parallel()
	root := t.TempDir()
	g := diskShard(t, filepath.Join(root, "giver"), "u1")
	defer g.Close()
	b1, _ := named(sess, t, g, 3, clientA, 1, 1, 0, create("a", "v", "1"))
	view := filepath.Join(root, "view")
	img, err := g.SnapshotDocs(sess, view)
	if err != nil {
		t.Fatal(err)
	}
	tk := diskShard(t, filepath.Join(root, "taker"), "u1")
	defer tk.Close()
	staging, err := tk.StageDocStore()
	if err != nil {
		t.Fatal(err)
	}
	copyTree(t, view, staging)
	if err := img.End(sess); err != nil {
		t.Fatal(err)
	}
	if _, err := tk.InstallDocStore(sess, staging, 3, img.LCP, img.LCP); err != nil {
		t.Fatal(err)
	}
	b2, ops := named(sess, t, tk, 4, clientA, 1, 1, 0, create("a", "v", "1"))
	if b2.stale || len(ops) != 0 || !reflect.DeepEqual(b1.res, b2.res) {
		t.Fatalf("after a copy by files: stale %v, %d ops, %+v; want the first answer %+v", b2.stale, len(ops), b2.res, b1.res)
	}
}

// A client id goes into store keys: one that could not is refused.
func TestNames_BadClientID(t *testing.T) {
	sess := NewSession() // this goroutine's
	defer sess.Close()
	s := memShard(t)
	for _, c := range []string{"short", "has/a/slash/in/it/somewhere", "has space in it somewhere"} {
		b := &writeBatch{client: c, uuid: "u1", reqs: []WriteReq{create("a", "v", "1")}}
		b.reqs[0].Serial = 1
		ops, err := s.ApplyBatches(sess, 1, []*writeBatch{b})
		if err != nil || len(ops) != 0 || b.res[0].Status != 400 {
			t.Fatalf("client id %q: %d ops, %+v, %v", c, len(ops), b.res, err)
		}
	}
}

// An op's name and the names a replica keeps are packed by hand: they
// come back as they went in, and damaged bytes are an error, not names.
func TestNames_Packing(t *testing.T) {
	op := OpRec{Name: packName(clientA, 1<<40+7, 1<<40, 12)}
	n, ok := op.name()
	if !ok || string(n.client) != clientA || n.serial != 1<<40+7 || n.base != 1<<40 || n.floor != 12 {
		t.Fatalf("an op's name came back as %+v (%v)", n, ok)
	}
	if _, ok := (&OpRec{}).name(); ok {
		t.Fatal("an op with no name has one")
	}
	if _, ok := (&OpRec{Name: []byte{0x80}}).name(); ok {
		t.Fatal("a damaged name was taken")
	}
	in := []nameItem{
		{serial: 1, seq: 9, term: 1, version: 1, kind: KindIndex, created: true},
		{serial: 1<<63 + 5, seq: 1 << 50, term: 1 << 40, version: 1 << 33, kind: KindDelete},
		{serial: 3, seq: 11, term: 2, version: 7, kind: KindIndex},
	}
	var b []byte
	for _, it := range in {
		b = appendItem(b, it)
	}
	out, err := parseItems(b)
	if err != nil || !reflect.DeepEqual(in, out) {
		t.Fatalf("names came back as %+v (%v); want %+v", out, err, in)
	}
	for cut := 1; cut < len(b); cut++ {
		if items, err := parseItems(b[:cut]); err == nil && len(items) == len(in) {
			t.Fatalf("names cut at byte %d of %d came back whole", cut, len(b))
		}
	}
	if _, err := parseItems(b[:len(b)-1]); err == nil {
		t.Fatal("names with the last byte missing were taken")
	}
}

// The coordinator's side: serials are never given twice, the floor is
// the first serial of the oldest request still being sent to the
// shard, and the token is the highest committed seq it was told.
func TestNames_CoordinatorSerialsFloorAndToken(t *testing.T) {
	w := newWriteNames()
	if !validClient(w.id) || w.id == newWriteNames().id {
		t.Fatalf("client id %q", w.id)
	}
	k, other := ShardKey{"i", 0}, ShardKey{"i", 1}
	a, uuid, since := w.begin(k, "u1", 3)
	if a != 1 || uuid != "u1" || since != 0 {
		t.Fatalf("first request: serial %d, token %s/%d", a, uuid, since)
	}
	o, _, _ := w.begin(other, "u1", 2)
	b, _, _ := w.begin(k, "u1", 1)
	if o != 4 || b != 6 {
		t.Fatalf("serials %d, %d; want 4, 6", o, b)
	}
	if f := w.floor(k); f != a {
		t.Fatalf("floor %d with the request at %d still being sent", f, a)
	}
	w.end(k, a)
	if f := w.floor(k); f != b {
		t.Fatalf("floor %d; want %d, the oldest request still being sent to the shard", f, b)
	}
	w.end(k, b)
	if f := w.floor(k); f != 7 {
		t.Fatalf("floor %d with nothing being sent; want the next serial, 7", f)
	}
	w.learn(k, "u1", 40)
	w.learn(k, "u1", 30)
	if _, uuid, since := w.begin(k, "u1", 1); uuid != "u1" || since != 40 {
		t.Fatalf("token %s/%d; want u1/40", uuid, since)
	}
	// the index was made anew: the old token says nothing about it
	if _, uuid, since := w.begin(k, "u2", 1); uuid != "u2" || since != 0 {
		t.Fatalf("token %s/%d for a new incarnation; want u2/0", uuid, since)
	}
	// a primary of a newer incarnation than this node's placement names
	// gave a token: it stands while the placement is behind, and when
	// the placement catches up
	w.learn(k, "u3", 9)
	if _, uuid, since := w.begin(k, "u2", 1); uuid != "u3" || since != 9 {
		t.Fatalf("token %s/%d with the placement behind; want the primary's, u3/9", uuid, since)
	}
	if _, uuid, since := w.begin(k, "u3", 1); uuid != "u3" || since != 9 {
		t.Fatalf("token %s/%d once the placement caught up; want u3/9", uuid, since)
	}
}

// A floor says the coordinator is done with every serial below it. So
// no floor may pass a serial that has been given to a request and not
// yet ended, even for the moment between the two: a replica that got
// such a floor would refuse the request.
func TestNames_NoFloorPassesARequestBeingBegun(t *testing.T) {
	w := newWriteNames()
	k := ShardKey{"i", 0}
	var highest atomic.Uint64 // the highest floor anyone has computed
	var bad, badFloor atomic.Uint64
	var wg sync.WaitGroup
	for g := 0; g < 8; g++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for i := 0; i < 20000 && bad.Load() == 0; i++ {
				first, _, _ := w.begin(k, "u1", 3)
				if h := highest.Load(); h > first && bad.CompareAndSwap(0, first) {
					badFloor.Store(h)
				}
				f := w.floor(k)
				for {
					h := highest.Load()
					if f <= h || highest.CompareAndSwap(h, f) {
						break
					}
				}
				w.end(k, first)
			}
		}()
	}
	wg.Wait()
	if first := bad.Load(); first != 0 {
		t.Fatalf("a floor of %d was computed while the request at serial %d was being begun", badFloor.Load(), first)
	}
}

// namedIn applies reqs on s as some of the writes of the request of
// client that begins at serial base: those with these serials.
func namedIn(sess *Session, t *testing.T, s *Shard, term int64, client string, base, since uint64, serials []uint64, reqs ...WriteReq) (*writeBatch, []OpRec) {
	t.Helper()
	for i := range reqs {
		reqs[i].Serial = serials[i]
	}
	b := &writeBatch{client: client, first: base, floor: base, since: since, uuid: s.Meta().UUID, reqs: reqs}
	ops, err := s.ApplyBatches(sess, term, []*writeBatch{b})
	if err != nil {
		t.Fatal(err)
	}
	return b, ops
}

// The writes of one request may come in several calls, each with some
// of them (WriteRPC.Base): a client's request whose writes go to one
// shard between others, or that arrives again while its first arrival
// is at work. Each write is applied once whatever calls it comes in,
// and a call of old and new writes applies the new.
func TestNames_RequestWhoseWritesComeInSeveralCalls(t *testing.T) {
	sess := NewSession() // this goroutine's
	defer sess.Close()
	s := memShard(t)
	c1, ops := namedIn(sess, t, s, 1, clientA, 1, 0, []uint64{1, 4}, create("a", "v", "1"), create("d", "v", "1"))
	if c1.stale || len(ops) != 2 {
		t.Fatalf("the first call: stale %v, %d ops; want 2", c1.stale, len(ops))
	}
	c2, ops := namedIn(sess, t, s, 1, clientA, 1, 0, []uint64{2}, create("b", "v", "1"))
	if c2.stale || len(ops) != 1 {
		t.Fatalf("a second call of the same request: stale %v, %d ops; want 1", c2.stale, len(ops))
	}
	again, ops := namedIn(sess, t, s, 1, clientA, 1, 0, []uint64{1, 4}, create("a", "v", "1"), create("d", "v", "1"))
	if again.stale || len(ops) != 0 || !reflect.DeepEqual(again.res, c1.res) {
		t.Fatalf("the first call again: stale %v, %d ops, %+v; want its first answers %+v", again.stale, len(ops), again.res, c1.res)
	}
	all, ops := namedIn(sess, t, s, 1, clientA, 1, 0, []uint64{1, 2, 3, 4},
		create("a", "v", "1"), create("b", "v", "1"), create("c", "v", "1"), create("d", "v", "1"))
	if all.stale || len(ops) != 1 || ops[0].DocID != "c" {
		t.Fatalf("a call of three old writes and a new one: stale %v, ops %+v; want the new one applied", all.stale, ops)
	}
	want := []WriteResult{c1.res[0], c2.res[0], all.res[2], c1.res[1]}
	if !reflect.DeepEqual(all.res, want) || all.res[2].Status != 201 {
		t.Fatalf("answers %+v; want %+v", all.res, want)
	}
	if n := nameRecords(sess, s, clientA); n != 3 {
		t.Fatalf("%d records of the request's names; want 3, one for each call that applied a write", n)
	}
	// the last op is rolled back: its name goes, the others stay
	s.SetGCP(3)
	if err := s.Resync(sess, 2, 4, nil, 3); err != nil {
		t.Fatal(err)
	}
	for serial, kept := range map[uint64]bool{1: true, 2: true, 3: false, 4: true} {
		if hasName(sess, t, s, clientA, serial) != kept {
			t.Fatalf("after the op of write 3 was rolled back: name of write %d kept is %v; want %v", serial, !kept, kept)
		}
	}
	// serials that do not rise, or under the base, name nothing
	for _, serials := range [][]uint64{{2, 2}, {3, 2}} {
		if b, ops := namedIn(sess, t, s, 2, clientB, 1, 3, serials, create("x", "v", "1"), create("y", "v", "1")); len(ops) != 0 || b.res[0].Status != 400 {
			t.Fatalf("serials %v: %d ops, %+v; want refused (400)", serials, len(ops), b.res)
		}
	}
	if b, ops := namedIn(sess, t, s, 2, clientB, 5, 3, []uint64{4}, create("x", "v", "1")); len(ops) != 0 || b.res[0].Status != 400 {
		t.Fatalf("a serial under the base: %d ops, %+v; want refused (400)", len(ops), b.res)
	}
}

// A probe asks whether a named write was applied, and applies nothing:
// the kept answer if it was, a noop with no seq if not. A coordinator
// asks before it answers a client that a write of its request was not
// needed (an update that changes nothing), when an earlier arrival of
// the request may be what made it so.
func TestNames_ProbeAsksAndAppliesNothing(t *testing.T) {
	sess := NewSession() // this goroutine's
	defer sess.Close()
	s := memShard(t)
	c1, _ := namedIn(sess, t, s, 1, clientA, 1, 0, []uint64{2}, create("b", "v", "1"))
	p, ops := namedIn(sess, t, s, 1, clientA, 1, 0, []uint64{2, 5}, WriteReq{Op: OpProbe, ID: "b"}, WriteReq{Op: OpProbe, ID: "e"})
	if p.stale || len(ops) != 0 {
		t.Fatalf("a probe: stale %v, %d ops; want none", p.stale, len(ops))
	}
	if !reflect.DeepEqual(p.res[0], c1.res[0]) {
		t.Fatalf("the probe of an applied write answered %+v; want the write's answer %+v", p.res[0], c1.res[0])
	}
	if r := p.res[1]; r.Result != ResultNoop || r.Seq != 0 || r.Status != 200 {
		t.Fatalf("the probe of a write that was not applied answered %+v; want a noop with no seq", r)
	}
	if d, err := s.Get(sess, "e"); err != nil || d != nil {
		t.Fatalf("a probe made a document: %+v, %v", d, err)
	}
	// the probed write can still be applied, once
	if b, ops := namedIn(sess, t, s, 1, clientA, 1, 0, []uint64{5}, create("e", "v", "1")); b.stale || len(ops) != 1 {
		t.Fatalf("the write, after its probe: stale %v, %d ops; want applied", b.stale, len(ops))
	}
	// a probe this replica cannot answer is refused, as the write would be
	g, err := OpenShard(ShardConfig{Key: ShardKey{"idx", 0}, UUID: "u1", KeepWriterOps: 2})
	if err != nil {
		t.Fatal(err)
	}
	defer g.Close()
	for i := 0; i < 10; i++ {
		mustApply(sess, t, g, 1, WriteReq{Op: OpIndex, ID: "x", Source: src("v", "1")})
	}
	g.SetGCP(10)
	if err := g.Truncate(sess, 10); err != nil {
		t.Fatal(err)
	}
	if b, _ := namedIn(sess, t, g, 1, clientA, 1, 0, []uint64{1}, WriteReq{Op: OpProbe, ID: "a"}); !b.stale {
		t.Fatal("a probe with a token from before the replica forgot was answered; it cannot tell")
	}
}
