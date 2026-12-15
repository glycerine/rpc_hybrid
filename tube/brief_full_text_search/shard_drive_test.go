package brief

// Test-drive phase for shard storage: randomized, seeded, model-based
// tests and edge cases beyond the behavioral specification.

import (
	"encoding/json"
	"fmt"
	"math/rand"
	"sort"
	"strings"
	"testing"
)

// randomReq draws a write against a small id space so ops collide.
func randomReq(rng *rand.Rand, word func() string) WriteReq {
	id := fmt.Sprintf("d%d", rng.Intn(15))
	switch rng.Intn(10) {
	case 0, 1:
		return del(id)
	case 2:
		return WriteReq{Op: OpUpdate, ID: id, Source: src("extra", word()), Upsert: rng.Intn(2) == 0}
	case 3:
		return WriteReq{Op: OpCreate, ID: id, Source: src("w", word())}
	default:
		return idx(id, "w", word())
	}
}

func words(rng *rand.Rand) func() string {
	vocab := []string{"alpha", "beta", "gamma", "delta", "omega"}
	return func() string { return vocab[rng.Intn(len(vocab))] }
}

func allDocs(sess *Session, t *testing.T, s *Shard) map[string]string {
	t.Helper()
	out := map[string]string{}
	after := ""
	for {
		docs, more, err := s.DocPage(sess, after, 1<<20)
		if err != nil {
			t.Fatal(err)
		}
		for _, d := range docs {
			out[d.ID] = string(d.Source)
		}
		if !more {
			return out
		}
		after = docs[len(docs)-1].ID
	}
}

// indexAgrees checks that, for every vocabulary word, bleve returns exactly
// the docs whose stored source contains it.
func indexAgrees(t *testing.T, s *Shard, docs map[string]string) {
	t.Helper()
	waitIdx(t, s)
	for _, w := range []string{"alpha", "beta", "gamma", "delta", "omega"} {
		var want []string
		for id, src := range docs {
			if strings.Contains(src, `"`+w+`"`) {
				want = append(want, id)
			}
		}
		sort.Strings(want)
		got := search(t, s, w)
		if fmt.Sprint(got) != fmt.Sprint(want) {
			t.Fatalf("word %s: index %v, docs %v", w, got, want)
		}
	}
}

// Primary apply against a plain map model: the stored docs always equal the
// model and the index agrees with the docs.
func TestShardDrive_RandomPrimaryOpsMatchModel(t *testing.T) {
	sess := NewSession() // this goroutine's
	defer sess.Close()
	for seed := int64(1); seed <= 5; seed++ {
		rng := rand.New(rand.NewSource(seed))
		w := words(rng)
		s := memShard(t)
		model := map[string]map[string]any{}
		for round := 0; round < 40; round++ {
			var reqs []WriteReq
			for i := 0; i < 1+rng.Intn(5); i++ {
				reqs = append(reqs, randomReq(rng, w))
			}
			_, res := mustApply(sess, t, s, 1, reqs...)
			for i, r := range reqs {
				applyModel(model, r, res[i])
			}
		}
		got := allDocs(sess, t, s)
		if len(got) != len(model) {
			t.Fatalf("seed %d: %d docs, model %d", seed, len(got), len(model))
		}
		for id, m := range model {
			var g map[string]any
			json.Unmarshal([]byte(got[id]), &g)
			if fmt.Sprint(g) != fmt.Sprint(m) {
				t.Fatalf("seed %d doc %s: %v vs model %v", seed, id, g, m)
			}
		}
		indexAgrees(t, s, got)
	}
}

func applyModel(model map[string]map[string]any, r WriteReq, res WriteResult) {
	if res.Status >= 300 || res.Result == ResultNoop {
		return
	}
	var m map[string]any
	json.Unmarshal(r.Source, &m)
	switch r.Op {
	case OpIndex, OpCreate:
		model[r.ID] = m
	case OpUpdate:
		if cur, ok := model[r.ID]; ok {
			mergeMaps(cur, m)
		} else {
			model[r.ID] = m
		}
	case OpDelete:
		delete(model, r.ID)
	}
}

// Randomized divergence and resync: a common committed base, then an old
// primary's unacked suffix on b and a new primary's suffix; after resync b
// equals the new primary exactly, docs and index.
func TestShardDrive_RandomDivergenceThenResyncConverges(t *testing.T) {
	sess := NewSession() // this goroutine's
	defer sess.Close()
	for seed := int64(1); seed <= 8; seed++ {
		rng := rand.New(rand.NewSource(seed))
		w := words(rng)
		old, b, np := memShard(t), memShard(t), memShard(t)
		var reqs []WriteReq
		for i := 0; i < 10+rng.Intn(10); i++ {
			reqs = append(reqs, randomReq(rng, w))
		}
		base, _ := mustApply(sess, t, old, 1, reqs...)
		gcp := old.Meta().LCP
		if err := b.ApplyReplica(sess, 1, base, gcp); err != nil {
			t.Fatal(err)
		}
		if err := np.ApplyReplica(sess, 1, base, gcp); err != nil {
			t.Fatal(err)
		}
		// old primary's unacked suffix reaches b only (maybe partially to np)
		reqs = reqs[:0]
		for i := 0; i < 1+rng.Intn(8); i++ {
			reqs = append(reqs, randomReq(rng, w))
		}
		tail, _ := mustApply(sess, t, old, 1, reqs...)
		b.ApplyReplica(sess, 1, tail, gcp)
		cut := rng.Intn(len(tail) + 1)
		np.ApplyReplica(sess, 1, tail[:cut], gcp)
		// np becomes primary of term 2 and writes more
		np.ObserveTerm(sess, 2)
		reqs = reqs[:0]
		for i := 0; i < rng.Intn(6); i++ {
			reqs = append(reqs, randomReq(rng, w))
		}
		mustApply(sess, t, np, 2, reqs...)
		// resync b from np
		k := b.ResyncPoint(np.Meta().GCP)
		ops, err := np.OpsFrom(sess, k+1, 1<<20, 1<<30)
		if err != nil {
			t.Fatal(err)
		}
		if err := b.Resync(sess, 2, k+1, ops, np.Meta().GCP); err != nil {
			t.Fatalf("seed %d: %v", seed, err)
		}
		if b.Meta().LCP != np.Meta().LCP {
			t.Fatalf("seed %d: lcp %d vs %d", seed, b.Meta().LCP, np.Meta().LCP)
		}
		bd, nd := allDocs(sess, t, b), allDocs(sess, t, np)
		if fmt.Sprint(bd) != fmt.Sprint(nd) {
			t.Fatalf("seed %d: diverged\n b=%v\nnp=%v", seed, bd, nd)
		}
		indexAgrees(t, b, bd)
		// and b's op log now matches np's op for op
		bo, _ := b.OpsFrom(sess, 1, 1<<20, 1<<30)
		no, _ := np.OpsFrom(sess, 1, 1<<20, 1<<30)
		for i := range no {
			if bo[i].Seq != no[i].Seq || bo[i].Term != no[i].Term || bo[i].DocID != no[i].DocID {
				t.Fatalf("seed %d: op %d differs: %+v vs %+v", seed, i, bo[i], no[i])
			}
		}
	}
}

// Large documents go through yogadb's value log; they must round-trip
// through get, copy pages and op-log reads.
func TestShardDrive_LargeDocumentsRoundTrip(t *testing.T) {
	sess := NewSession() // this goroutine's
	defer sess.Close()
	s := memShard(t)
	big := strings.Repeat("lorem ipsum dolor ", 40000) // ~720 KB
	b, _ := json.Marshal(map[string]string{"body": big, "tag": "huge"})
	ops, res := mustApply(sess, t, s, 1, WriteReq{Op: OpIndex, ID: "big", Source: b})
	if res[0].Status != 201 {
		t.Fatalf("%+v", res)
	}
	d, _ := s.Get(sess, "big")
	if len(d.Source) != len(b) {
		t.Fatalf("get: %d vs %d bytes", len(d.Source), len(b))
	}
	got, _ := s.OpsFrom(sess, 1, 10, 1<<30)
	if len(got) != 1 || len(got[0].Source) != len(ops[0].Source) {
		t.Fatal("op log lost the large source")
	}
	docs, _, _ := s.DocPage(sess, "", 1)
	if len(docs) != 1 || len(docs[0].Source) != len(b) {
		t.Fatal("doc page lost the large source")
	}
	waitIdx(t, s)
	if got := search(t, s, "huge"); len(got) != 1 {
		t.Fatalf("search %v", got)
	}
}

// Ids with odd bytes (slashes, unicode, the d/ prefix itself) are just ids.
func TestShardDrive_StrangeIDs(t *testing.T) {
	sess := NewSession() // this goroutine's
	defer sess.Close()
	s := memShard(t)
	ids := []string{"a/b", "d/x", "o/0000000000000001", "m/meta", "ünï©ødé", " space ", strings.Repeat("x", MaxDocIDBytes)}
	var reqs []WriteReq
	for _, id := range ids {
		reqs = append(reqs, idx(id, "t", "v"))
	}
	_, res := mustApply(sess, t, s, 1, reqs...)
	for i := range res {
		if res[i].Status != 201 {
			t.Fatalf("%q: %+v", ids[i], res[i])
		}
	}
	for _, id := range ids {
		if d, _ := s.Get(sess, id); d == nil {
			t.Fatalf("lost %q", id)
		}
	}
	if m := s.Meta(); m.UUID != "u1" || m.LCP != uint64(len(ids)) {
		t.Fatalf("meta clobbered by ids: %+v", m)
	}
	if len(allDocs(sess, t, s)) != len(ids) {
		t.Fatal("doc page count")
	}
	_, res = mustApply(sess, t, s, 1, idx(strings.Repeat("x", MaxDocIDBytes+1), "t", "v"))
	if res[0].Status != 400 {
		t.Fatal("oversize id accepted")
	}
}

// Close is idempotent; operations after Close fail cleanly.
func TestShardDrive_UseAfterClose(t *testing.T) {
	sess := NewSession() // this goroutine's
	defer sess.Close()
	s, err := OpenShard(ShardConfig{Key: ShardKey{"i", 0}, UUID: "u"})
	if err != nil {
		t.Fatal(err)
	}
	s.Close()
	s.Close()
	if _, _, err := s.ApplyPrimary(sess, 1, []WriteReq{idx("a")}); err == nil {
		t.Fatal("apply after close")
	}
	if _, err := s.Get(sess, "a"); err == nil {
		t.Fatal("get after close")
	}
}

// Truncation never removes ops the indexer has not consumed.
func TestShardDrive_TruncateRespectsIndexer(t *testing.T) {
	sess := NewSession() // this goroutine's
	defer sess.Close()
	s := memShard(t)
	s.cfg.KeepOps = 0
	var reqs []WriteReq
	for i := 0; i < 20; i++ {
		reqs = append(reqs, idx(fmt.Sprintf("d%d", i), "w", "alpha"))
	}
	mustApply(sess, t, s, 1, reqs...)
	waitIdx(t, s)
	s.SetGCP(20)
	if err := s.Truncate(sess, 20); err != nil {
		t.Fatal(err)
	}
	if m := s.Meta(); m.OplogLow != 21 {
		t.Fatalf("%+v", m)
	}
	// new writes still index fine after a full truncation
	mustApply(sess, t, s, 1, idx("late", "w", "beta"))
	waitIdx(t, s)
	if got := search(t, s, "beta"); fmt.Sprint(got) != "[late]" {
		t.Fatalf("%v", got)
	}
}
