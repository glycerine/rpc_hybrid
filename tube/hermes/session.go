package hermes

import "github.com/glycerine/yogadb"

// Session is one goroutine's session on one replica's store. A
// yogadb.SessionPerGoro belongs to the goroutine that made it, and a
// replica's store is reached from many: the tick loop, the reconcile loop,
// each circuit's reader, each client circuit, each pre-copy given, and the
// caller of Attach. So each of those makes a Session (Replica.NewSession,
// Service.NewSession) when it starts, passes it to every call that reaches
// the store, and closes it when it ends. It never hands it to another
// goroutine. A goroutine that drives several replicas, as tests do, keeps
// one Session for each.
//
// A replica closes and reopens its database while it runs (a directory
// given or taken, dirsync.go), and a yogadb session is a session on one
// database. A Session therefore makes its yogadb session for the database
// that is open when it is used, and a new one when that has been reopened.
type Session struct {
	r       *Replica
	db      *yogadb.FlexDB
	perGoro *yogadb.SessionPerGoro
}

// NewSession makes a Session on r for the calling goroutine.
func (r *Replica) NewSession() *Session { return &Session{r: r} }

// NewSession makes a Session on s's replica for the calling goroutine.
func (s *Service) NewSession() *Session { return s.replica.NewSession() }

// mustBeFor panics unless sess was made for r: a Session on another replica
// would reach the other replica's database.
func (sess *Session) mustBeFor(r *Replica) {
	if sess == nil || sess.r != r {
		panic("hermes: a call on a replica with a Session made for another (or none)")
	}
}

// on returns the yogadb session on db, the replica's database as of now
// (read under r.mu). Holding db, the Session keeps a closed database from
// being collected, so a reopened one is never at the same address.
func (sess *Session) on(db *yogadb.FlexDB) *yogadb.SessionPerGoro {
	if sess.db != db {
		sess.Close()
		sess.db, sess.perGoro = db, db.NewSessionPerGoro()
	}
	return sess.perGoro
}

// Close ends the session. The Session can be used again afterwards: the
// next call that reaches the store makes a new one.
func (sess *Session) Close() {
	if sess.perGoro != nil {
		// Hermes opens Views and WriteTxs only through View and Update,
		// which close them before returning, so between calls the session
		// holds nothing open and Close cannot fail.
		if err := sess.perGoro.Close(); err != nil {
			panic(err)
		}
		sess.db, sess.perGoro = nil, nil
	}
}
