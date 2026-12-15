package hermes

import (
	"context"
	"math"
	"testing"
	"time"
)

func TestCAShlc(t *testing.T) {
	record := &Value{Key: "k", Hlc: 31, Vtyp: 7, Value: []byte{0, 0xff}}
	legacy := &Value{Key: "k", Vtyp: 7}
	for _, tc := range []struct {
		name   string
		stored *Value
		expect *Value
		swap   bool
	}{
		{"match", record, record, true},
		{"different HLC", record, &Value{Hlc: 30, Vtyp: 7, Value: record.Value}, false},
		{"highest HLC", record, &Value{Hlc: math.MaxInt64, Vtyp: 7, Value: record.Value}, false},
		{"zero HLC", record, &Value{Vtyp: 7, Value: record.Value}, false},
		{"different type", record, &Value{Hlc: 31, Vtyp: 8, Value: record.Value}, false},
		{"different bytes", record, &Value{Hlc: 31, Vtyp: 7, Value: []byte{0xff}}, false},
		{"stored zero HLC", legacy, &Value{Vtyp: 7}, true},
		{"create absent", nil, nil, true},
		{"expected absence", legacy, nil, false},
		{"expected present", nil, &Value{}, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			sess := sessions{} // this subtest's goroutine's
			defer sess.close()
			r := newFixture(t, "a").nodes["a"]
			if tc.stored != nil {
				r.cell("k").state = KeyState{Value: tc.stored, Clock: tc.stored.Hlc, Revision: 1, ID: 1}
				r.clock = tc.stored.Hlc
			}
			s := &Service{replica: r, period: time.Second}
			ctx, cancel := context.WithTimeout(t.Context(), time.Second)
			defer cancel()
			write := &Value{Vtyp: 9} // the entire replacement fits in the type
			got, err := s.CAShlc(ctx, sess.svc(s), "k", 2, tc.expect, write)
			if err != nil || got.Swapped != tc.swap || !got.Before.Equal(tc.stored) {
				t.Fatalf("CAShlc returned swapped=%t before=%+v err=%v", got.Swapped, got.Before, err)
			}
			read, err := s.Do(ctx, sess.svc(s), Request{Key: "k", ID: 3})
			if err != nil {
				t.Fatal(err)
			}
			if tc.swap {
				if !resultMatches("k", read, Result{Before: write}) || tc.stored != nil && read.Before.Hlc <= tc.stored.Hlc {
					t.Fatalf("replacement has wrong value or version: %+v", read.Before)
				}
			} else if !read.Before.Equal(tc.stored) {
				t.Fatalf("failed comparison changed the record to %+v", read.Before)
			}
		})
	}
}

func TestEarlyValidationReplay(t *testing.T) {
	f := newFixture(t, "a", "b", "c")
	a, b, c := f.nodes["a"], f.nodes["b"], f.nodes["c"]
	q := Request{ID: 1, Kind: Put, Write: Bytes("x")}
	a.Try(f.sess.of(a), q)
	invs := a.Tick(f.sess.of(a))
	inv := packetTo(t, invs, "c", Invalidate)
	early := inv
	early.Kind = Validate
	early.State = nil
	c.Deliver(f.sess.of(c), early)
	c.Deliver(f.sess.of(c), inv)
	if _, done, _ := c.Try(f.sess.of(c), Request{ID: 2}); done {
		t.Fatal("VAL accepted before INV")
	}
	// Lose all subsequent VALs and first ACKs. A and B remain alive.
	b.Deliver(f.sess.of(b), packetTo(t, invs, "b", Invalidate))
	replay := c.Tick(f.sess.of(c))
	for _, m := range replay {
		replies := f.nodes[m.To].Deliver(f.sess.of(f.nodes[m.To]), m)
		c.Deliver(f.sess.of(c), packetTo(t, replies, "c", Acknowledge))
	}
	requireResult(t, f.sess, c, Request{ID: 2}, Result{Before: q.Write})
}
