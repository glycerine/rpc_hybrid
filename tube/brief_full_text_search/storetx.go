package brief

import (
	"sort"

	"github.com/glycerine/yogadb"
)

// storeTx is how a shard writes its document store: one yogadb Batch,
// committed without fsync (Shard.update syncs, or defers syncing, by
// durability). yogadb transactions are durable by definition, and so
// flush the memtable and fsync when they begin and again at Commit; a
// batch does neither, so a load can put every fsync off to its end.
//
// Reads see the batch's own pending writes over the committed store,
// which is all a transaction gave Brief: every write to a shard's store
// runs under Shard.mu, so nothing else changes the store meanwhile.
// After the load phase a batch commit is replayed whole or not at all,
// so the mutations and the shard meta written with them stay atomic: it
// is one CRC-checked MEMWAL record, or, when that would pass 8 MB (a
// group commit of many small docs), records bracketed as a MEMWAL
// transaction (yogadb v0.22.14). Only a batch larger than a whole 1 GB
// memtable is made durable in parts.
type storeTx struct {
	db      *yogadb.SessionPerGoro // the writing goroutine's, for the shard's store
	pending map[string]pendingKV
	// inline: write records in storeFormatInline (sources in them)
	inline bool
	// codec compresses sources put (putSource); cbuf is its scratch
	codec *sourceCodec
	cbuf  *[]byte
	// names, writers: the names this batch adds, by request, and the
	// client records it has read or changed, decoded (requests.go).
	// They are written once, by commit, however many ops of the batch
	// changed them. rolled: the requests whose names a rollback in this
	// batch has seen to.
	names   map[nameID]*namesBuf
	writers map[string]*writerBuf
	rolled  map[nameID]struct{}
}

type pendingKV struct {
	val  []byte
	vtyp uint64
	del  bool
}

func newStoreTx(db *yogadb.SessionPerGoro) *storeTx {
	return &storeTx{db: db, pending: map[string]pendingKV{}}
}

// Get returns key's value as this batch has left it.
func (tx *storeTx) Get(key string) ([]byte, bool, uint64, yogadb.HLC, error) {
	if p, ok := tx.pending[key]; ok {
		if p.del {
			return nil, false, 0, 0, nil
		}
		return p.val, true, p.vtyp, 0, nil
	}
	return tx.db.Get(key)
}

// Put sets key in the batch. The HLC is assigned at commit; 0 here.
func (tx *storeTx) Put(key string, value []byte, vtyp uint64) (yogadb.HLC, error) {
	tx.pending[key] = pendingKV{val: value, vtyp: vtyp}
	return 0, nil
}

// Delete removes key in the batch.
func (tx *storeTx) Delete(key string) error {
	tx.pending[key] = pendingKV{del: true}
	return nil
}

// DeleteRange deletes the keys in [begKey, endKey] (inclusive as asked)
// that the store or this batch holds. A batch has no range delete, so
// the keys are listed and deleted one by one; Brief uses it to drop an
// op-log prefix, a bounded run of keys. includeLarge is accepted for
// the transaction API's shape: every key is deleted whatever its size.
func (tx *storeTx) DeleteRange(includeLarge bool, begKey, endKey string, begInclusive, endInclusive bool) (int64, bool, error) {
	in := func(k string) bool {
		if k < begKey || (k == begKey && !begInclusive) {
			return false
		}
		return k < endKey || (k == endKey && endInclusive)
	}
	var keys []string
	err := tx.db.View(func(ro *yogadb.ReadOnlyTx) error {
		ro.AscendRange(begKey, endKey+"\x00", func(k string, _ []byte, _ uint64, _ yogadb.HLC) bool {
			if in(k) {
				keys = append(keys, k)
			}
			return true
		})
		return nil
	})
	if err != nil {
		return 0, false, err
	}
	for k, p := range tx.pending {
		if !p.del && in(k) {
			keys = append(keys, k)
		}
	}
	n := int64(0)
	for _, k := range keys {
		if p, ok := tx.pending[k]; ok && p.del {
			continue
		}
		tx.pending[k] = pendingKV{del: true}
		n++
	}
	return n, false, nil
}

// ownedValueBytes: a value larger than this is given to the store
// without a copy (Batch.SetOwned).
const ownedValueBytes = 64 << 10

// commit writes the batch, without fsync, in key order.
func (tx *storeTx) commit() error {
	if err := tx.flushNames(); err != nil {
		return err
	}
	if len(tx.pending) == 0 {
		return nil
	}
	keys := make([]string, 0, len(tx.pending))
	for k := range tx.pending {
		keys = append(keys, k)
	}
	sort.Strings(keys)
	b := tx.db.NewBatch()
	defer b.Close()
	for _, k := range keys {
		p := tx.pending[k]
		if p.del {
			b.Delete(k)
			continue
		}
		// a large value is handed over, not copied: nothing changes the
		// bytes a storeTx is given (fresh encodings, and sources nothing
		// writes to), and the store keeps only a VLOG pointer to them
		set := b.Set
		if len(p.val) > ownedValueBytes {
			set = b.SetOwned
		}
		if err := set(k, p.val, p.vtyp); err != nil {
			return err
		}
	}
	_, err := b.Commit(false)
	return err
}
