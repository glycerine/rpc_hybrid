package brief

import (
	"sync"
	"sync/atomic"
)

// The shard phase reads a search's candidates from the store and decodes
// their sources. sourceCache keeps decoded sources, node-wide, within a
// budget of bytes (an estimate of each decoded source's size), evicting
// the least recently used: documents searched often are decoded once.
// An entry is the version of a document (its term and seq) it was
// decoded from; a lookup reads the document's record (its version, not
// its source) and uses the entry only if the version is the same.
// Entries are shared by searches, read-only, as the store's documents
// are.

// sourceDecodes counts the sources the shard phase decodes.
var sourceDecodes atomic.Int64

// defaultSourceCacheBytes is the cache's budget unless set.
const defaultSourceCacheBytes = 64 << 20

type srcKey struct {
	sh *Shard
	id string
}

type srcEntry struct {
	key        srcKey
	rec        DocRec
	src        map[string]any
	size       int64
	prev, next *srcEntry
}

type sourceCache struct {
	mu     sync.Mutex
	m      map[srcKey]*srcEntry
	lru    srcEntry // sentinel: lru.next is the most recently used
	used   int64
	budget int64
}

var theSourceCache = newSourceCache(defaultSourceCacheBytes)

func newSourceCache(budget int64) *sourceCache {
	c := &sourceCache{m: map[srcKey]*srcEntry{}, budget: budget}
	c.lru.prev, c.lru.next = &c.lru, &c.lru
	return c
}

// setSourceCacheBytes sets the cache's budget, returning the old one.
func setSourceCacheBytes(n int64) int64 {
	c := theSourceCache
	c.mu.Lock()
	defer c.mu.Unlock()
	old := c.budget
	c.budget = n
	c.evict()
	return old
}

// bytes is what the cache holds.
func (c *sourceCache) bytes() int64 {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.used
}

// sourceSize estimates the memory of a source decoded, with its bytes.
func sourceSize(rec *DocRec) int64 { return int64(3*len(rec.Source) + len(rec.ID) + 256) }

// get returns the decoded source of sh's document id at version (term,
// seq), if the cache has it.
func (c *sourceCache) get(sh *Shard, id string, term int64, seq uint64) (*DocRec, map[string]any, bool) {
	c.mu.Lock()
	defer c.mu.Unlock()
	e := c.m[srcKey{sh, id}]
	if e == nil || e.rec.Term != term || e.rec.Seq != seq {
		return nil, nil, false
	}
	c.unlink(e)
	c.pushFront(e)
	return &e.rec, e.src, true
}

// put keeps rec's decoded source, unless it alone is over the budget.
func (c *sourceCache) put(sh *Shard, rec *DocRec, src map[string]any) (*DocRec, map[string]any) {
	size := sourceSize(rec)
	c.mu.Lock()
	defer c.mu.Unlock()
	if size > c.budget/4 {
		return rec, src
	}
	k := srcKey{sh, rec.ID}
	if old := c.m[k]; old != nil {
		c.unlink(old)
		c.used -= old.size
	}
	e := &srcEntry{key: k, rec: *rec, src: src, size: size}
	c.m[k] = e
	c.pushFront(e)
	c.used += size
	c.evict()
	return &e.rec, e.src
}

// dropShard forgets sh's entries (it is closing).
func (c *sourceCache) dropShard(sh *Shard) {
	c.mu.Lock()
	defer c.mu.Unlock()
	for e := c.lru.next; e != &c.lru; {
		next := e.next
		if e.key.sh == sh {
			c.unlink(e)
			delete(c.m, e.key)
			c.used -= e.size
		}
		e = next
	}
}

func (c *sourceCache) evict() {
	for c.used > c.budget && c.lru.prev != &c.lru {
		e := c.lru.prev
		c.unlink(e)
		delete(c.m, e.key)
		c.used -= e.size
	}
}

func (c *sourceCache) unlink(e *srcEntry) {
	e.prev.next, e.next.prev = e.next, e.prev
	e.prev, e.next = nil, nil
}

func (c *sourceCache) pushFront(e *srcEntry) {
	e.prev, e.next = &c.lru, c.lru.next
	c.lru.next.prev = e
	c.lru.next = e
}

// docHead reads id's document record, its source left in the store
// when it is kept out of line (nil Source then): its version.
func (s *Shard) docHead(sess *Session, id string) (*DocRec, error) {
	if !s.rlockDB() {
		return nil, ErrClosed
	}
	defer s.dbmu.RUnlock()
	b, found, _, _, err := sess.on(s.db).Get(docKey(id))
	if err != nil || !found {
		return nil, err
	}
	d := &DocRec{}
	if err := unmarshalAliasing(b, d); err != nil {
		return nil, err
	}
	return d, nil
}

// cachedDoc is sh's document id, decoded: from the cache when its
// version is there, else read, decoded and kept. nil if it is gone.
func (s *Shard) cachedDoc(sess *Session, id string) (*DocRec, map[string]any, error) {
	head, err := s.docHead(sess, id)
	if err != nil || head == nil {
		return nil, nil, err
	}
	if rec, src, ok := theSourceCache.get(s, id, head.Term, head.Seq); ok {
		return rec, src, nil
	}
	if head.Source == nil {
		if !s.rlockDB() {
			return nil, nil, ErrClosed
		}
		err := loadSource(sess.on(s.db), head)
		s.dbmu.RUnlock()
		if err != nil {
			return nil, nil, err
		}
	}
	sourceDecodes.Add(1)
	src, err := decodeSource(head.Source)
	if err != nil {
		src = map[string]any{}
	}
	rec, src := theSourceCache.put(s, head, src)
	return rec, src, nil
}

// decodedOf is rec's source decoded: the cache's, if it has rec's
// version (nothing is added: a scan of every document would only evict
// what searches use).
func (s *Shard) decodedOf(rec *DocRec) map[string]any {
	if _, src, ok := theSourceCache.get(s, rec.ID, rec.Term, rec.Seq); ok {
		return src
	}
	sourceDecodes.Add(1)
	src, err := decodeSource(rec.Source)
	if err != nil {
		src = map[string]any{}
	}
	return src
}
