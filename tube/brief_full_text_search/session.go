package brief

import "github.com/glycerine/yogadb"

// Session is one goroutine's way into the shards' document stores. yogadb
// serves calls only through a SessionPerGoro, which belongs to the
// goroutine that made it, and a shard is used by many goroutines at once
// (request handlers, replication, its indexer and syncer), so a shard
// cannot hold one. Instead every goroutine that reads or writes shards
// makes a Session where it starts, passes it down, and closes it when it
// ends. A Session keeps one yogadb session per store it has used: a
// request may touch several shards, and a shard's store is replaced when
// it is cleared or copied anew.
//
// Never share a Session between goroutines: give each its own.
type Session struct {
	perDB map[*yogadb.FlexDB]*yogadb.SessionPerGoro
}

// NewSession returns a Session for the calling goroutine.
func NewSession() *Session {
	return &Session{perDB: map[*yogadb.FlexDB]*yogadb.SessionPerGoro{}}
}

// on returns the yogadb session for db, made on first use.
func (sess *Session) on(db *yogadb.FlexDB) *yogadb.SessionPerGoro {
	if sess == nil {
		panic("brief: a store was used without a Session")
	}
	p := sess.perDB[db]
	if p == nil {
		p = db.NewSessionPerGoro()
		sess.perDB[db] = p
	}
	return p
}

// Close ends the Session. Call it on the goroutine that made it.
func (sess *Session) Close() {
	if sess == nil {
		return
	}
	for db, p := range sess.perDB {
		if err := p.Close(); err != nil {
			panic(err)
		}
		delete(sess.perDB, db)
	}
}
