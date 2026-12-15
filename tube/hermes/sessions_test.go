package hermes

import "testing"

// sessions are one goroutine's Sessions, one for each replica it drives. A
// test, or a goroutine a test starts, that calls into replicas keeps its
// own and closes them when it ends; it never hands them to another
// goroutine. A fixture is built and driven on its test's goroutine, and
// holds that goroutine's.
type sessions map[*Replica]*Session

// of is this goroutine's Session on r.
func (sess sessions) of(r *Replica) *Session {
	s := sess[r]
	if s == nil {
		s = r.NewSession()
		sess[r] = s
	}
	return s
}

// svc is this goroutine's Session on s's replica.
func (sess sessions) svc(s *Service) *Session { return sess.of(s.replica) }

func (sess sessions) close() {
	for r, s := range sess {
		s.Close()
		delete(sess, r)
	}
}

// rows is the exact number of live rows in r's database, read with this
// goroutine's Session on it.
func (sess sessions) rows(t testing.TB, r *Replica) int64 {
	t.Helper()
	n, err := sess.of(r).on(r.disk.db).LenExact()
	if err != nil {
		t.Fatal(err)
	}
	return n
}
