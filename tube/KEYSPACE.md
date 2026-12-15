# KEYSPACE.md: nested key paths for the Tube key-value store

Status: built, except `READ_SUBTREE` and tup `find` (see Implementation
steps). The code is in `keypath.go`, `kv.go`, `dirhandle.go`, `actions.go`
and `cmd/tup/paths.go`.

## Goal

Today Tube's key-value store has two levels: a table, then the keys in it.
This plan generalizes the table into a *path* of any depth, such as:

    universe/solarsystem/earth/europe/france/paris/block-12/address-7/dupont/jean

A directory at any depth holds keys and child directories. That includes the
root directory, which is writable like any other. Directories can be empty.

The leaf does not change: the same `leased.Leaf` as today, with its key
string, value bytes, Vtype, version, leases and HLC.

Users always see readable slash-separated paths: in the Go API, on the wire
and in tup. Inside the store the separators are zero bytes, so that byte-ordered
key ranges still work (see Storage encoding).

## Rule: no backward compatibility

At this stage backward compatibility adds a great deal of complexity and
brings no benefit, so this design has none. In particular:

- The path API replaces the table API. No table method, ticket field or op
  survives alongside it.
- Stores, snapshots and logs written by earlier versions are not read and not
  migrated. A cluster is started fresh on the new version.
- There is no format version stamp, no detection of an old format, and no
  support for clusters that mix versions.

Proposals for this work must not add compatibility code.

## How it works today

All of this is in `kv.go`.

- The live store is one yogadb keyspace.
- A leaf is stored at row key `table + "\x00" + key`.
- A marker row, `table + "\x00"` → `"table"`, makes a table exist.
- `putLeafTx` writes that marker again on every write.
- The table is everything before the first `\x00`. A key may contain `\x00`;
  a table name may not.
- `RenameTable` copies every leaf, inside one replicated apply.
- `DeleteTable` and `RenameTable` first scan the table for live leases
  (`tableLeaseBlocksRemoval`).
- `ShowKeys("")` lists the tables by scanning the *whole store*
  (`snapshotData`).
- Range and prefix scans (`scanTable`) work on the contiguous row range of one
  table.
- `keySizeError` limits `len(table) + 1 + len(key)` to
  `yogadb.MaxKeySize`, which is 2048 bytes.
- The `Ticket` carries `Table` (zid 5), `Key` (zid 3), `NewTableName` (zid 9)
  and `KeyEndx` (zid 60).
- The ops are `READ`, `WRITE`, `CAS`, `DELETE_KEY`, `SHOW_KEYS`, `MAKE_TABLE`,
  `DELETE_TABLE`, `RENAME_TABLE`, `READ_KEYRANGE` and `READ_PREFIX_RANGE`.
  They are applied in `tube.go` (around line 10925) and in `actions.go`.

These parts depend on table names:

| Where | What it does with tables |
|---|---|
| `kv.go` | storage encoding, scans, the snapshot image (`Tables`, `LeafTables`, `Leafz`), the `"dead"` table |
| `actions.go`, `tube.go` | ticket construction, apply, key size validation, `leaderServedLocalRead` |
| `par.go`, `persistor.go` | copy the snapshot image fields |
| `czar.go`, `cmd/member`, `cmd/hermes` | table `hermes`, key `czar` |
| `brief_full_text_search/tubectl.go`, `wipe.go` | fakes hierarchy with a table-name prefix (`brief-prod-`); lists tables with `ShowKeys("")` |
| `cmd/tup/tup.go` | every table command |

## Design choice: the path goes in the row key

Each row key is the encoded path of its directory followed by the key. This is
today's design, generalized from one segment to many.

- A point read, write, CAS or delete is **one lookup**, as now.
- Every subtree is a **contiguous key range**. A recursive delete, a move, a
  subtree lease check or a subtree scan is one range walk.
- The keys of one directory form a contiguous range, sorted as today. Range
  and prefix scans therefore work unchanged.

The costs:

- Moving a directory copies its subtree, which is O(subtree). Today's
  `RenameTable` already copies its whole table.
- Each row key repeats its path. The encoded path counts against the
  2048-byte key limit. Eleven 20-byte segments use about 250 bytes.

### Rejected alternative: directory IDs

The alternative stores rows as `(dirID, key)` and keeps a separate table of
`(parentID, name) → childID` entries, like file-system inodes.

What it gains:

- O(1) move.
- Short keys.

What it costs:

- Resolving a path takes one lookup per level before the real one. Hiding
  that needs a path→ID cache, and the cache must stay coherent across moves
  and deletes.
- Subtrees are no longer contiguous, so recursive operations become tree
  walks.

Tube's workload is lookups, not moves, so the costs win.

## Storage encoding

    esc(seg)   = seg with each 0x00 byte replaced by 0x00 0xFF
    enc(path)  = esc(s1) 0x00 0x01  esc(s2) 0x00 0x01 ... esc(sn) 0x00 0x01
    enc(root)  = ""

    directory marker row:  "K" enc(p) 0x00 0x00       → "dir"
    leaf row:              "K" enc(p) 0x00 0x02 key   → leased.Leaf (msgpack, as today)

Every row of the tree starts with the byte `K`, so the whole tree is the key
range `["K", "L")`. The same yogadb also holds PAR's checkpoint row
(`parApplicationKey`, "tube PAR application checkpoint"). Without the prefix
that row would sit among the root's child directories, and a recursive delete
of the root would erase it. The range tables below leave the `K` out.

A segment may not be empty. Any other bytes are allowed in a segment,
including `/` and `0x00`.

The key follows the `0x00 0x02` tag raw and is not escaped. It is the last
thing in the row, so it may hold any bytes, as today.

### Why not a bare 0x00 separator

Keys may contain `0x00`. With one plain separator these two rows collide:

- key `b\x00k` in directory `a` encodes as `a\x00b\x00k`;
- key `k` in directory `a/b` also encodes as `a\x00b\x00k`.

The tags keep the cases apart:

- `00 01` ends a directory segment;
- `00 02` starts a key;
- `00 00` is the directory's own marker;
- `00 FF` is a literal zero byte inside a segment.

The encoding preserves order: rows sort by path segment by segment, then by
key.

### Ranges

Under `enc(p)`, the next bytes decide the order:

1. the marker (`00 00`);
2. then the leaves (`00 02 …`);
3. then the child subtrees.

A child's escaped first segment starts with a byte from `01` to `FF`, or with
`00 FF`. Both sort after `00 02`.

| Wanted | Key range |
|---|---|
| the leaves of `p` | `[enc(p) 00 02, enc(p) 00 03)` |
| the whole subtree of `p` | `[enc(p), prefixEnd(enc(p)))`; for the root, the whole store |
| the immediate child directories of `p` | a skip-scan from `enc(p) 00 03` (below) |

To skip-scan for children:

1. Read the first row in the range. It is the marker of the first child, `c`.
2. Emit `c`, then seek to `prefixEnd(enc(p/c))`.
3. Repeat.

This takes one seek per child and never walks a child's subtree. It replaces
today's whole-store scan for `ShowKeys("")`.

The terminator `00 01` cannot occur inside an escaped segment, so a row
decodes back into its path and key unambiguously.

### Directory markers and invariant I1

Every directory except the root has a marker row. Markers are what let
empty directories exist and let "not found" differ from "empty". The root
needs none: it always exists.

**Invariant I1:** if any row exists under path `p`, then the markers of `p`
and of every ancestor of `p` exist.

I1 keeps writes cheap:

1. A write first does one `Get` of its directory's marker.
2. If the marker is present, every ancestor exists too, and the write is a
   single `Put`.
3. If it is missing, the write walks up the path and creates the missing
   markers (`mkdir -p`).

Today a write does two `Put`s.

A marker's value is the bytes `dir`. It can become a metadata record later,
for example to hold access rules.

### Key size

The limit is `len(enc(p)) + 2 + len(key) ≤ yogadb.MaxKeySize`. It is checked
at admission, as `validateTicketKeySizes` does today, so an oversized path
never reaches the log.

## Semantics

### Creation

- `Write` and `CAS` create any missing directories on their path.
- `MakeDir(p)` is `mkdir -p`. It succeeds if `p` already exists.

### Names

- A key and a child directory in the same directory may share a name. They
  live in different tag spaces.
- tup shows a directory with a trailing `/`.

### Reading a directory that does not exist

`ShowKeys`, `List` and the scans return `ErrKeyNotFound`, as `scanTable` does
today for a missing table. An existing empty directory returns an empty
result.

### Deleting a directory

- `DeleteDir(p, recursive=false)` deletes `p`'s keys and its marker. It fails
  if `p` has child directories.
- `DeleteDir(p, recursive=true)` deletes the whole subtree.
- Deleting the root removes everything below it. The root itself still
  exists, empty. PAR's checkpoint row, outside the tree, stays.
- Deleting a directory that does not exist succeeds and changes nothing.

Either form is **one log entry**: the new op `DELETE_DIR`. Each replica
applies it as a range delete within one transaction.

The lease rule is today's: the delete fails if any key in the range holds a
live lease that belongs to someone else. Checking this is one range scan.

**Cost:** yogadb's `DeleteRange` (db.go:5326) writes a tombstone for each key
in the range. So the apply costs O(rows in the subtree) on every replica, and
the entries behind it wait. Today a `DeleteTable` on a huge table has the same
cost.

### Moving a directory

`MoveDir(old, new)` copies the subtree under `new`, then range-deletes `old`.
It is one log entry and one transaction. It:

- fails if `new` exists, if `old` does not, or if `new` is inside `old`;
- creates `new`'s parent directories;
- refuses if the subtree holds a live lease, because moving a key changes its
  identity under its leasor;
- keeps each leaf's version, lease and value.

It costs O(subtree) at apply time, as delete does.

### Scans and leases

- Range and prefix scans stay within one directory, as today.
- A later op, `READ_SUBTREE`, can return every leaf under a path in path order,
  with a row limit and a resume key. It is one range walk, and the leader can
  serve it locally.
- The `"dead"` table becomes the path `dead`. `leafExpiredAutoDelete` compares
  paths instead of table names.

## API

    type Path []Key                      // segments; empty = root
    func ParsePath(s string) (Path, error)
    func (p Path) String() string        // "/universe/solarsystem"; the root is "/"
    func (p Path) Text() Key             // String() as a Key, for the methods below

Text syntax:

- Segments are separated by `/`.
- A leading `/` is optional. Both `""` and `/` mean the root.
- `\/` and `\\` escape a slash or a backslash inside a segment.
- An empty segment, as in `a//b`, is an error.
- API paths are always absolute. Only tup has relative paths.

The table methods are replaced. Each one that took `table Key` now takes path
text in its place, still of type `Key`: "hermes", "universe/solarsystem", or
"" for the root. The methods are on `Session`, and on `TubeNode` with a
trailing `sess` argument:

| Method | Op | Notes |
|---|---|---|
| `Write(ctx, p, key, val, …)` | `WRITE` | creates missing directories |
| `CAS(ctx, p, key, …)` | `CAS` | creates missing directories |
| `Read(ctx, p, key, …)` | `READ` | |
| `DeleteKey(ctx, p, key, …)` | `DELETE_KEY` | |
| `ReadKeyRange(ctx, p, key, keyEndx, …)` | `READ_KEYRANGE` | within `p` |
| `ReadPrefixRange(ctx, p, prefix, …)` | `READ_PREFIX_RANGE` | within `p` |
| `ShowKeys(ctx, p, …)` | `SHOW_KEYS` | the keys of `p` |
| `ListDir(ctx, p, …)` | `LIST_DIR` | the child directories of `p`, as leaves named by the child |
| `MakeDir(ctx, p, …)` | `MAKE_DIR` | replaces `MakeTable` |
| `DeleteDir(ctx, p, recursive, …)` | `DELETE_DIR` | replaces `DeleteTable` |
| `MoveDir(ctx, old, new, …)` | `MOVE_DIR` | replaces `RenameTable` |

Programs that build paths can use a directory handle instead of formatting
strings. Its methods build the same tickets:

    d := sess.Dir(tube.Path{"universe", "solarsystem"})   // or sess.DirAt("universe/solarsystem")
    d.Write(ctx, key, val, …); d.Read(ctx, key, …); d.List(ctx, …); d.Child("earth") …
    d.MoveTo(ctx, newPath, …)   // the handle then names newPath

## Wire and ticket changes

`Ticket` fields change as follows:

- `Table Key` (zid 5) is replaced by `Path Key` (zid 5): the path text as
  the caller gave it. An empty `Path` means the root.
- `NewTableName` is replaced by `NewPath Key` (zid 9), used by `MOVE_DIR`.
- `Recursive bool` (zid 84) is added, used by `DELETE_DIR`.

The path travels as text. The leader parses it at admission
(`validateTicketKeySizes`): a path that does not parse, or a path and key too
long to store, fails the ticket there and never reaches the log. Each replica
parses the text again when it applies the entry. Parsing is deterministic, so
every replica gets the same segments.

The ops `MAKE_TABLE`, `DELETE_TABLE` and `RENAME_TABLE` are renamed to
`MAKE_DIR`, `DELETE_DIR` and `MOVE_DIR`. `LIST_DIR` (20) is added; it is a read,
served like `SHOW_KEYS`. `READ_SUBTREE` comes later.

On the server, every op works on `Path`. That covers the apply functions, the
reads, `leaderServedLocalRead` and `validateTicketKeySizes`, which then
measures `len(enc(path))`.

## The snapshot image

The portable image (`Tables`, `LeafTables`, `Leafz` in `KVStore`) is replaced
by raw rows:

    Rows []KVRow   // {K string; V []byte}: yogadb rows in key order

`snapshotRows` copies the rows out and `replaceWithSnapshot` writes them back,
with no knowledge of the encoding. `par.go` and `persistor.go` copy `Rows`.

`KVStore.All`, `String`, `Len`, `Merge` and `clone` are rewritten over the row
iterator. `KVTable` becomes `KVDir`.

## Users to update

- **czar, member, hermes:** the table `hermes` becomes the path `hermes`. The
  calls change only in their types.
- **brief:** keeps its table-name prefixes (`brief-prod-` + name) for now:
  each of its tables is a directory one level below the root. `DropTables`
  lists the root's directories with `ListDir("")` and deletes its own with
  `DeleteDir(name, recursive=true)`. Turning the prefix into a real directory
  (`brief/prod/` + name, dropped by one `DeleteDir("brief/prod")`) changes
  brief's table names and its tests, so it is left for later.
- **tup:** see the next section.

## tup

tup gets a current directory, shown in the prompt:
`[node_1 connected](/universe/solarsystem) >`.

| Command | Meaning |
|---|---|
| `cd path`, `cd ..`, `cd /`, `cd` | change the current directory; `cd` alone goes to `/` (`use` is removed) |
| `ls [path]`, `show [path]`, `,,` | child directories (with a trailing `/`), then keys |
| `mkdir path` | `mkdir -p` |
| `rmdir path` | delete a directory that has no child directories |
| `rmdir -r path` | delete a subtree |
| `mv old new` | move a directory |
| (`newtable`, `rmtable`) | removed: use `mkdir` and `rmdir` |
| `find path` | `READ_SUBTREE`, once it exists |

The other commands keep their syntax. Wherever they take a table today, they
take a relative or absolute path: `,a/b key`, `@a/b key val`, `+a/b`,
`^prefix a/b`, `show a/b`. tup resolves a relative path against the current
directory.

## Implementation steps

Steps 1 to 5 are built. The tests:

1. **The `Path` type, `ParsePath`/`String`, and `enc`/`dec`** (`keypath.go`).
   `keypath_test.go`:
   - `TestParsePathAndString`, `TestPathRelations`: the text syntax and its
     round trip, bad paths, parent/child/contains.
   - `TestRowEncodingOrderAndRanges`: on random paths over the bytes the
     encoding must handle (`00`, `01`, `02`, `FF`, `/`), row order equals the
     path-then-marker-then-leaves-then-children order; rows decode back; and
     the subtree, leaf and child ranges hold exactly the rows they should.
     PAR's checkpoint row lies outside the tree.
2. **`KVStore` on the new encoding** (`kv.go`). `keypath_test.go`:
   - `TestKVStoreDirectoriesAgainstOracle`: 1500 random puts, deletes,
     mkdirs, deletes of directories (recursive or not) and moves, on paths
     that collide often, against a map-based oracle. After every step every
     directory, child list and key matches, and I1 holds. At the end, a clone
     and a store opened from its row image match too.
   - `TestKVStoreDirectoryEdges`: empty versus missing directories, keys at
     the root, a key and a directory sharing a name, deep moves, refusing a
     move into itself, deleting the root without touching PAR's row, bad
     paths, and over-long paths.
3. **Ticket and ops, `Session`/`TubeNode` methods, `Dir` handles.**
   `kvdir_cluster_test.go`, on a 3-node cluster:
   - `TestKVDirectoriesReplicated`: deep write, read, CAS and prefix scan;
     keys at the root; list, mkdir, an empty directory and a missing one; a
     bad path refused at admission; a move that keeps versions; a lease that
     blocks a recursive delete and a move; delete refused with children and
     done recursively; and every replica ends with the same tree.
   - `TestKVDirHandle`: the `Dir` handle through a client session.
4. **Callers.** czar, member and hermes needed no change. brief's
   `DropTables` uses `ListDir` and `DeleteDir`; its prefixes stay (see Users
   to update).
5. **tup** (`cmd/tup/tup.go`, `cmd/tup/paths.go`). `TestResolvePath` covers
   relative and absolute paths, `..`, `.` and escapes. There is no scripted
   tup session test: tup's main dials a real cluster.
6. **Later:** `READ_SUBTREE` and tup `find`.
