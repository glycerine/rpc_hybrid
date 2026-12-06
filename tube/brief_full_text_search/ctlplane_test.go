package brief

import (
	"context"
	"errors"
	"sync"
	"testing"
	"time"
)

var bg = context.Background()

func TestMemControlPlane_CASCreateConflictDelete(t *testing.T) {
	cp := NewMemControlPlane()
	if _, err := cp.Get(bg, "t", "k"); !errors.Is(err, ErrNotFound) {
		t.Fatalf("want not found, got %v", err)
	}
	v1, err := cp.CAS(bg, "t", "k", 0, []byte("one"))
	if err != nil || v1 <= 0 {
		t.Fatalf("create: %v %v", v1, err)
	}
	// create again must conflict
	if _, err := cp.CAS(bg, "t", "k", 0, []byte("x")); !errors.Is(err, ErrCASConflict) {
		t.Fatalf("want conflict, got %v", err)
	}
	// stale version must conflict
	v2, err := cp.CAS(bg, "t", "k", v1, []byte("two"))
	if err != nil || v2 <= v1 {
		t.Fatalf("update: %v %v", v2, err)
	}
	if _, err := cp.CAS(bg, "t", "k", v1, []byte("three")); !errors.Is(err, ErrCASConflict) {
		t.Fatalf("stale CAS: %v", err)
	}
	got, _ := cp.Get(bg, "t", "k")
	if string(got.Val) != "two" || got.Version != v2 {
		t.Fatalf("got %+v", got)
	}
	if err := cp.Delete(bg, "t", "k", v1); !errors.Is(err, ErrCASConflict) {
		t.Fatalf("stale delete: %v", err)
	}
	if err := cp.Delete(bg, "t", "k", v2); err != nil {
		t.Fatal(err)
	}
	if _, err := cp.Get(bg, "t", "k"); !errors.Is(err, ErrNotFound) {
		t.Fatal("deleted key still present")
	}
}

// Values handed out must not alias the store.
func TestMemControlPlane_NoAliasing(t *testing.T) {
	cp := NewMemControlPlane()
	val := []byte("abc")
	cp.CAS(bg, "t", "k", 0, val)
	val[0] = 'X'
	got, _ := cp.Get(bg, "t", "k")
	if string(got.Val) != "abc" {
		t.Fatal("store aliased caller's slice")
	}
	got.Val[0] = 'Y'
	got2, _ := cp.Get(bg, "t", "k")
	if string(got2.Val) != "abc" {
		t.Fatal("caller aliased store")
	}
}

func TestMemControlPlane_ListSorted(t *testing.T) {
	cp := NewMemControlPlane()
	for _, k := range []string{"c", "a", "b"} {
		cp.CAS(bg, "t", k, 0, []byte(k))
	}
	cp.CAS(bg, "other", "z", 0, nil)
	l, err := cp.List(bg, "t")
	if err != nil || len(l) != 3 || l[0].Key != "a" || l[2].Key != "c" {
		t.Fatalf("%v %v", l, err)
	}
}

func TestMemControlPlane_FaultInjection(t *testing.T) {
	cp := NewMemControlPlane()
	cp.FailNext(2)
	if _, err := cp.CAS(bg, "t", "k", 0, nil); !errors.Is(err, ErrUnavailable) {
		t.Fatal("expected injected failure 1")
	}
	if _, err := cp.Get(bg, "t", "k"); !errors.Is(err, ErrUnavailable) {
		t.Fatal("expected injected failure 2")
	}
	if _, err := cp.CAS(bg, "t", "k", 0, nil); err != nil {
		t.Fatal(err)
	}
	cp.SetDown(true)
	if _, err := cp.Get(bg, "t", "k"); !errors.Is(err, ErrUnavailable) {
		t.Fatal("down")
	}
	cp.SetDown(false)
	if n := cp.Writes(); n != 1 {
		t.Fatalf("writes counter %d", n)
	}
}

type counterRec struct{ N int }

func TestUpdateRecord_CreatesAndUpdates(t *testing.T) {
	cp := NewMemControlPlane()
	got, err := UpdateRecord(bg, cp, "t", "k", func(old *counterRec) (*counterRec, error) {
		if old != nil {
			t.Fatal("expected nil old")
		}
		return &counterRec{N: 1}, nil
	})
	if err != nil || got.N != 1 {
		t.Fatal(err)
	}
	got, err = UpdateRecord(bg, cp, "t", "k", func(old *counterRec) (*counterRec, error) {
		return &counterRec{N: old.N + 1}, nil
	})
	if err != nil || got.N != 2 {
		t.Fatal(err)
	}
	var r counterRec
	if _, err := GetRecord(bg, cp, "t", "k", &r); err != nil || r.N != 2 {
		t.Fatal(err)
	}
}

// Concurrent increments through UpdateRecord never lose an update.
func TestUpdateRecord_RetriesOnConflict(t *testing.T) {
	cp := NewMemControlPlane()
	var wg sync.WaitGroup
	for i := 0; i < 20; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			_, err := UpdateRecord(bg, cp, "t", "k", func(old *counterRec) (*counterRec, error) {
				n := 0
				if old != nil {
					n = old.N
				}
				return &counterRec{N: n + 1}, nil
			})
			if err != nil {
				t.Error(err)
			}
		}()
	}
	wg.Wait()
	var r counterRec
	GetRecord(bg, cp, "t", "k", &r)
	if r.N != 20 {
		t.Fatalf("lost updates: %d", r.N)
	}
}

func TestUpdateRecord_NoChangeWritesNothing(t *testing.T) {
	cp := NewMemControlPlane()
	UpdateRecord(bg, cp, "t", "k", func(*counterRec) (*counterRec, error) { return &counterRec{1}, nil })
	w := cp.Writes()
	_, err := UpdateRecord(bg, cp, "t", "k", func(*counterRec) (*counterRec, error) { return nil, ErrNoChange })
	if !errors.Is(err, ErrNoChange) || cp.Writes() != w {
		t.Fatalf("err=%v writes %d->%d", err, w, cp.Writes())
	}
}

func TestUpdateRecord_PropagatesMutatorErrorAndUnavailability(t *testing.T) {
	cp := NewMemControlPlane()
	boom := errors.New("boom")
	if _, err := UpdateRecord(bg, cp, "t", "k", func(*counterRec) (*counterRec, error) { return nil, boom }); !errors.Is(err, boom) {
		t.Fatal(err)
	}
	cp.SetDown(true)
	ctx, cancel := context.WithTimeout(bg, 50*time.Millisecond)
	defer cancel()
	if _, err := UpdateRecord(ctx, cp, "t", "k", func(*counterRec) (*counterRec, error) { return &counterRec{}, nil }); err == nil {
		t.Fatal("expected failure when control plane is down")
	}
}

func TestBumpVersion(t *testing.T) {
	cp := NewMemControlPlane()
	v1, err := BumpVersion(bg, cp)
	if err != nil {
		t.Fatal(err)
	}
	v2, _ := BumpVersion(bg, cp)
	if v2 != v1+1 {
		t.Fatalf("%d %d", v1, v2)
	}
	v, err := ReadVersion(bg, cp)
	if err != nil || v != v2 {
		t.Fatal(v, err)
	}
}
