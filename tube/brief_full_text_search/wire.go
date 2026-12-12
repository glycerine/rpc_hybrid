package brief

import "errors"

// Data-plane messages and the records Brief keeps in yogadb, serialized
// with greenpack. Document bodies (Source) stay the client's JSON bytes.

//go:generate greenpack

// ShardKey identifies one shard of one index.
type ShardKey struct {
	Index string `json:"index" zid:"0"`
	Shard int    `json:"shard" zid:"1"`
}

// WriteReq is one document write as sent by a coordinator.
type WriteReq struct {
	Op     string  `json:"op" zid:"0"`
	ID     string  `json:"id" zid:"1"`
	Source []byte  `json:"source,omitempty" zid:"2"` // full doc (index/create) or partial doc (update)
	Upsert bool    `json:"upsert,omitempty" zid:"3"` // update: create when missing
	IfSeq  *uint64 `json:"if_seq_no,omitempty" zid:"4"`
	IfTerm *int64  `json:"if_primary_term,omitempty" zid:"5"`
	// Ref: index/create of a file by path (brief index). Source is the
	// document read from the file, sent so the write can index it; the
	// store keeps only Ref (f/<seq>), and reads the file again for it.
	Ref *FileRef `json:"ref,omitempty" zid:"6"`
	// Serial names the write among those of its coordinator
	// (WriteRPC.Client), which sends the same serial with every try of
	// it (requests.go). 0: the write has no name.
	Serial uint64 `json:"-" zid:"7"`
	// ExtVersion: external versioning (ES version_type=external): the
	// write applies only if this is above the document's version (at or
	// above it, ExtGTE), and the document takes it as its version.
	ExtVersion *int64 `json:"version,omitempty" zid:"8"`
	ExtGTE     bool   `json:"version_gte,omitempty" zid:"9"`
}

// FileRef is a document version kept by path: the file the operator
// guarantees stays where it is, unchanged, for as long as the index
// does. Size and MtimeNs tell a read whether the file is still that
// version; Blake3 is its content hash.
type FileRef struct {
	Path    string `json:"path" zid:"0"` // absolute
	Rel     string `json:"rel" zid:"1"`  // as brief index showed it: the source's "path"
	Size    int64  `json:"size" zid:"2"`
	MtimeNs int64  `json:"mtime_ns" zid:"3"`
	Blake3  []byte `json:"blake3" zid:"4"`
}

// WriteResult is the per-item outcome of a write.
type WriteResult struct {
	ID      string `json:"_id" zid:"0"`
	Result  string `json:"result" zid:"1"`
	Status  int    `json:"status" zid:"2"`
	Seq     uint64 `json:"_seq_no,omitempty" zid:"3"`
	Term    int64  `json:"_primary_term,omitempty" zid:"4"`
	Version int64  `json:"_version,omitempty" zid:"5"`
	Error   string `json:"error,omitempty" zid:"6"`
	// Shard is the shard number the write went to (set by the
	// coordinator). Not part of OpenSearch's responses.
	Shard int `json:"-" zid:"7"`
}

// DocRec is the stored state of one document (d/<id>).
type DocRec struct {
	ID      string `json:"id" zid:"0"`
	Term    int64  `json:"term" zid:"1"`
	Seq     uint64 `json:"seq" zid:"2"`
	Version int64  `json:"version" zid:"3"`
	Source  []byte `json:"source" zid:"4"`
	// Ref: this version is kept by path (f/<Seq>), and Source was read
	// from the file. Carried when a doc is copied to another replica.
	Ref *FileRef `json:"ref,omitempty" zid:"5"`

	// stored: Source was loaded from its version record (v/<Seq> or
	// f/<Seq>), so that record exists. Not serialized.
	stored bool
	// FileError: kept by path, and the file is missing or no longer this
	// version; Source then has no body. Set when read, never stored.
	FileError string `json:"file_error,omitempty" zid:"6"`

	// fileBody: kept by path and read for the indexer, the file's content
	// in place of Source (nil then), indexed without its JSON
	// (fileFields). Not serialized.
	fileBody []byte
}

// FileErr is why a doc kept by path was read without its body: its file
// is missing or changed. nil when Source is whole.
func (d *DocRec) FileErr() error {
	if d == nil || d.FileError == "" {
		return nil
	}
	return errors.New(d.FileError)
}

// OpRec is one entry of the shard operation log (o/<seq>). Ops are
// whole-document writes, so replay in seq order is idempotent. Prev is the
// before-image, used to roll back an unacknowledged suffix.
type OpRec struct {
	Seq     uint64  `json:"seq" zid:"0"`
	Term    int64   `json:"term" zid:"1"`
	DocID   string  `json:"doc" zid:"2"`
	Kind    int     `json:"kind" zid:"3"`
	Source  []byte  `json:"source,omitempty" zid:"4"`
	Version int64   `json:"version" zid:"5"`
	Prev    *DocRec `json:"prev,omitempty" zid:"6"`
	// Size is the length of Source, kept in the op log, where Source is
	// stored out of line (verKey).
	Size int64 `json:"size,omitempty" zid:"7"`
	// Ref: the version this op wrote is kept by path (f/<Seq>). Shipped
	// with Source so a replica indexes the body and stores the path.
	Ref *FileRef `json:"ref,omitempty" zid:"8"`
	// Name names the write this op applied, if its coordinator named
	// it: the client id and the write's serial, with the first serial of
	// the request the write came in and the client's floor that came
	// with it (packName, requests.go). One field, packed: it is in every
	// op record and every replication frame. Every replica that applies
	// the op keeps the name, and drops the client's requests under the
	// floor.
	Name []byte `json:"name,omitempty" zid:"9"`
}

// ShardMeta is the persistent replication state of one replica (m/meta).
type ShardMeta struct {
	Index      string `json:"index" zid:"0"`
	Shard      int    `json:"shard" zid:"1"`
	UUID       string `json:"uuid" zid:"2"`
	LCP        uint64 `json:"lcp" zid:"3"`         // local checkpoint: highest contiguous applied seq
	GCP        uint64 `json:"gcp" zid:"4"`         // global checkpoint known here (<= LCP)
	KnownTerm  int64  `json:"known_term" zid:"5"`  // highest term seen
	SyncedTerm int64  `json:"synced_term" zid:"6"` // term whose primary this log is a prefix of
	OplogLow   uint64 `json:"oplog_low" zid:"7"`   // lowest seq still in o/*
	// Format is the store's record format (storeFormat*); 0 in a store
	// written before formats were recorded (storeFormatInline)
	Format int `json:"format,omitempty" zid:"8"`
	// Clean: the store was closed with every commit synced. False while
	// the store is open (cleared, and synced, when it is opened).
	Clean bool `json:"clean,omitempty" zid:"9"`
	// Async: the store's commits are acknowledged before they are synced
	// (Shard.SetDurability); synced itself before the first such commit.
	// A store found with Async and without Clean was stopped with
	// commits unsynced: Shard.MayHaveLostOps.
	Async bool `json:"async,omitempty" zid:"10"`
	// ReqLow: the names this replica has forgotten, other than under a
	// client's floor, were of ops below ReqLow. A named write with no
	// name here whose token (WriteRPC.Since) is under ReqLow-1 is
	// refused: it may be one of them (requests.go).
	ReqLow uint64 `json:"req_low,omitempty" zid:"11"`
}

// ReplicateReq is a primary-to-replica frame (method "replicate").
type ReplicateReq struct {
	Shard   ShardKey `json:"shard" zid:"0"`
	Term    int64    `json:"term" zid:"1"`
	Primary string   `json:"primary" zid:"2"`
	GCP     uint64   `json:"gcp" zid:"3"`
	Kind    int      `json:"kind" zid:"4"`
	From    uint64   `json:"from,omitempty" zid:"5"`
	Ops     []OpRec  `json:"ops,omitempty" zid:"6"`
	Docs    []DocRec `json:"docs,omitempty" zid:"7"`
	CopyLCP uint64   `json:"copy_lcp,omitempty" zid:"8"`
	UUID    string   `json:"uuid,omitempty" zid:"9"`  // index incarnation; replicas reject a mismatch
	File    string   `json:"file,omitempty" zid:"10"` // KindFile*: the giver's jsync service name, one per try at a copy by files
	// CopyID names one try at a copy by pages, in each of its frames: the
	// id the taker offered in its last Hello answer (ReplicateResp.Copy).
	// A frame of another try is no part of the copy.
	CopyID uint64 `json:"copy_id,omitempty" zid:"14"`
	// KindCopyEnd: Names is what the giver keeps of the names of writes
	// (its c/ and q/ records, Shard.Names) as of CopyLCP, and ReqLow its
	// ShardMeta.ReqLow, at least 1: the taker then vouches for what the
	// giver does. ReqLow 0: the copy brings no names (requests.go).
	Names  []byte `json:"names,omitempty" zid:"15"`
	ReqLow uint64 `json:"req_low,omitempty" zid:"16"`
	// A read lease for the backup: LeaseStamp is a Stamp the backup sent
	// (in the incarnation LeaseEpoch), and the backup may serve reads
	// until LeaseNanos after it, by its own clock. 0: no grant.
	LeaseEpoch int64 `json:"lease_epoch,omitempty" zid:"11"`
	LeaseStamp int64 `json:"lease_stamp,omitempty" zid:"12"`
	LeaseNanos int64 `json:"lease_nanos,omitempty" zid:"13"`
}

// ReplicateResp is the replica's answer.
type ReplicateResp struct {
	LCP      uint64 `json:"lcp" zid:"0"`
	NeedFrom uint64 `json:"need_from,omitempty" zid:"1"`
	Path     string `json:"path,omitempty" zid:"2"` // KindFileBegin: the taker's staging directory
	// KindFileStatus: a value that changes while the push writes into the
	// staging directory; -1 if the taker no longer expects this giver.
	Activity int64 `json:"activity,omitempty" zid:"3"`
	// Stamp is the replica's monotonic clock (nanoseconds into its
	// incarnation StampEpoch) when it took the request: what the primary
	// echoes to grant a read lease (ReplicateReq.LeaseStamp).
	StampEpoch int64 `json:"stamp_epoch,omitempty" zid:"4"`
	Stamp      int64 `json:"stamp,omitempty" zid:"5"`
	// KindFileBegin: the newest store format the taker reads; 0 from a
	// taker from before store formats (storeFormatInline)
	MaxFormat int `json:"max_format,omitempty" zid:"6"`
	// KindHello: the taker's offer of one copy by pages, the id its giver
	// puts in that copy's frames (ReplicateReq.CopyID)
	Copy uint64 `json:"copy,omitempty" zid:"7"`
}

// WireErr carries an error across the wire, keeping the typed errors the
// protocol depends on.
type WireErr struct {
	Code     string `json:"code" zid:"0"`
	Msg      string `json:"msg" zid:"1"`
	Known    int64  `json:"known,omitempty" zid:"2"`
	NeedFrom uint64 `json:"need_from,omitempty" zid:"3"`
	Hint     string `json:"hint,omitempty" zid:"4"`
}

// Envelope is the reply framing shared by both transports.
type Envelope struct {
	Err  *WireErr `json:"err,omitempty" zid:"0"`
	Body []byte   `json:"body,omitempty" zid:"1"`
}

// WriteRPC asks a shard primary to apply writes (method "write").
type WriteRPC struct {
	Shard ShardKey   `json:"shard" zid:"0"`
	Reqs  []WriteReq `json:"reqs" zid:"1"`
	// Client is the coordinator's id, long and random and new each time
	// it starts; with each write's Serial it names the write, the same
	// on every try (requests.go). "" names nothing: the writes are
	// applied as often as they arrive.
	Client string `json:"client,omitempty" zid:"2"`
	// Floor: Client is done with every serial under it that it sent to
	// this shard; it will not send one of them again.
	Floor uint64 `json:"floor,omitempty" zid:"3"`
	// Since is the writes' token: a seq of the shard incarnation UUID
	// that Client knew to be committed when it gave the writes their
	// serials. If one of them is ever applied, its seq is above it.
	Since uint64 `json:"since,omitempty" zid:"4"`
	UUID  string `json:"uuid,omitempty" zid:"5"`
	// Base, if not 0, is the first serial of the request the writes are
	// of, and they are some of its writes: their serials rise, none
	// under Base, and need not follow one another. So one request's
	// writes can go out in several calls, to one shard or to many, and
	// from more than one coordinator (idempotency.go). 0: the request is
	// the writes of this call, numbered one by one from the first's
	// serial.
	Base uint64 `json:"base,omitempty" zid:"6"`
}

type WriteRPCResp struct {
	Results []WriteResult `json:"results" zid:"0"`
	// Point is a committed seq of the shard incarnation UUID: a token
	// for the client's next writes.
	Point uint64 `json:"point,omitempty" zid:"1"`
	UUID  string `json:"uuid,omitempty" zid:"2"`
}

// TokenRPC asks a node for a token of a shard it holds (method "token"):
// a committed seq of the incarnation its replica is of, for a
// coordinator that has none or an old one (requests.go). Any replica's
// GCP is one; the primary's is the newest.
type TokenRPC struct {
	Shard ShardKey `json:"shard" zid:"0"`
}

type TokenRPCResp struct {
	Point uint64 `json:"point,omitempty" zid:"0"`
	UUID  string `json:"uuid,omitempty" zid:"1"`
}

// BlockWaitRPC asks a shard primary to confirm the write block: it answers
// once its config is blocked at Term or later and every write it admitted
// has committed or failed (method "blockwait", DETAILED_DESIGN §20.6).
type BlockWaitRPC struct {
	Shard   ShardKey `json:"shard" zid:"0"`
	Term    int64    `json:"term" zid:"1"`
	Unblock bool     `json:"unblock,omitempty" zid:"2"` // wait for the block to be cleared
}

type BlockWaitResp struct {
	Term int64 `json:"term" zid:"0"`
}

// ESScanRPC evaluates an Elasticsearch query over one shard replica's
// documents (method "esscan", DETAILED_DESIGN §20.5).
type ESScanRPC struct {
	Shard   ShardKey `json:"shard" zid:"0"`
	Query   []byte   `json:"query,omitempty" zid:"1"`   // query DSL JSON; empty = match_all
	Mapping []byte   `json:"mapping,omitempty" zid:"2"` // the index's ES mappings JSON
	Sort    []byte   `json:"sort,omitempty" zid:"3"`    // normalized sort JSON
	Size    int      `json:"size" zid:"4"`              // top hits wanted; -1 = every match
	After   []byte   `json:"after,omitempty" zid:"5"`   // search_after JSON array
	PIT     string   `json:"pit,omitempty" zid:"6"`     // local PIT id on this node
	Runtime []byte   `json:"runtime,omitempty" zid:"7"` // runtime_mappings JSON
	Now     int64    `json:"now" zid:"8"`               // epoch ms for date math
	ShardIx int      `json:"shard_ix" zid:"9"`          // shard index within the request (for _shard_doc)
	Stats   []byte   `json:"stats,omitempty" zid:"10"`  // dfs: global term statistics JSON
	DFS     bool     `json:"dfs,omitempty" zid:"11"`    // only gather term statistics
	// Scroll (with PIT): the shard keeps the search's matches, sorted,
	// as light references in the PIT (a scroll cursor), and answers the
	// first Size; Next: the next Size of them, loaded as of the PIT
	Scroll bool `json:"scroll,omitempty" zid:"12"`
	OS     bool `json:"os,omitempty" zid:"13"` // OpenSearch dialect: OpenSearch's scoring
	// Restrict is the user's document- and field-level security on the
	// index (osSecRestrict JSON); empty: none
	Restrict []byte `json:"restrict,omitempty" zid:"14"`
	// Aggs: the search's aggregations (JSON), which the shard collects
	// over its matches as partial results (es_aggs_part.go); empty: none
	Aggs []byte `json:"aggs,omitempty" zid:"15"`
	Next bool   `json:"next,omitempty" zid:"16"`
	// KeepMs, with Next: the scroll's keep-alive, which the PIT then has
	KeepMs int64 `json:"keep_ms,omitempty" zid:"17"`
}

type ESScanResp struct {
	Total int64   `json:"total" zid:"0"`
	Hits  []ESHit `json:"hits" zid:"1"`
	Stats []byte  `json:"stats,omitempty" zid:"2"` // dfs answer
	// MaxScore is the best score of every match on the shard (hits
	// holds only the top by the sort); nil with no match or no score
	MaxScore *float64 `json:"max_score,omitempty" zid:"3"`
	// Aggs: the shard's partial aggregations (JSON map of aggPart)
	Aggs []byte `json:"aggs,omitempty" zid:"4"`
	// NoAggs: the shard could not collect them (an aggregation's error,
	// which the coordinator reports by aggregating the documents)
	NoAggs bool `json:"no_aggs,omitempty" zid:"5"`
}

// ESHit is one matching document with its score and sort values.
type ESHit struct {
	Doc   DocRec  `json:"doc" zid:"0"`
	Score float64 `json:"score" zid:"1"`
	Sort  []byte  `json:"sort,omitempty" zid:"2"` // JSON array
	// Matched are the named queries the doc matched (matched_queries)
	Matched []string `json:"matched,omitempty" zid:"3"`
	// Inner is the hit's inner_hits object (JSON), if a nested query
	// asked for them
	Inner []byte `json:"inner,omitempty" zid:"4"`
}

// ESPitRPC opens (Open) or closes a point in time on one shard replica.
type ESPitRPC struct {
	Shard ShardKey `json:"shard" zid:"0"`
	Open  bool     `json:"open" zid:"1"`
	ID    string   `json:"id,omitempty" zid:"2"`
	TTLms int64    `json:"ttl_ms" zid:"3"`
}

type ESPitResp struct {
	ID    string `json:"id" zid:"0"`
	Found bool   `json:"found" zid:"1"`
}

// GetRPC fetches documents from one replica (method "get").
type GetRPC struct {
	Shard ShardKey `json:"shard" zid:"0"`
	IDs   []string `json:"ids" zid:"1"`
}

type GetRPCResp struct {
	Docs []DocRec `json:"docs" zid:"0"` // found docs only
}

// StatusRPC asks a node for its local replicas (method "status").
type StatusRPC struct {
	Verbose bool `json:"verbose" zid:"0"`
	// Index, if set: only the replicas of this index's shards.
	Index string `json:"index,omitempty" zid:"1"`
}

type StatusRPCResp struct {
	Node     string          `json:"node" zid:"0"`
	Replicas []ReplicaStatus `json:"replicas" zid:"1"`
}

// ReplicaStatus is a snapshot for admin and tests.
type ReplicaStatus struct {
	Node     string            `json:"node" zid:"0"`
	Shard    string            `json:"shard" zid:"1"`
	Role     string            `json:"role" zid:"2"`
	Term     int64             `json:"term" zid:"3"`
	Primary  string            `json:"primary" zid:"4"`
	InSync   []string          `json:"in_sync" zid:"5"`
	LCP      uint64            `json:"lcp" zid:"6"`
	GCP      uint64            `json:"gcp" zid:"7"`
	Indexed  uint64            `json:"indexed" zid:"8"`
	OplogLow uint64            `json:"oplog_low" zid:"9"`
	Matches  map[string]uint64 `json:"matches,omitempty" zid:"10"`
	Docs     uint64            `json:"docs" zid:"11"`
	// FileCopies and PageCopies count full copies this replica gave as primary.
	FileCopies uint64 `json:"file_copies,omitempty" zid:"12"`
	PageCopies uint64 `json:"page_copies,omitempty" zid:"13"`
	// CopyFallback: why the last full copy this replica gave was a page
	// copy rather than a file copy (ErrNoFileCopy's reason), if it was.
	CopyFallback string `json:"copy_fallback,omitempty" zid:"14"`
	// Recovery is this replica's latest recovery (_cat/recovery).
	Recovery *RecoveryRec `json:"recovery,omitempty" zid:"15"`
	// UUID is the incarnation of the index the replica is of.
	UUID string `json:"uuid,omitempty" zid:"16"`
}

// RecoveryRec is a replica's latest recovery, as OpenSearch reports one
// (_cat/recovery): how the copy got its data. Type: empty_store or
// existing_store (opened with none, or with its own), peer (copied or
// caught up from Source, the primary). Stage: index (documents or files
// arriving), translog (replaying ops), done (back in sync). Times are
// Unix milliseconds; Stop is 0 while active.
type RecoveryRec struct {
	Type      string `json:"type" zid:"0"`
	Stage     string `json:"stage" zid:"1"`
	Source    string `json:"source,omitempty" zid:"2"`
	Start     int64  `json:"start" zid:"3"`
	Stop      int64  `json:"stop,omitempty" zid:"4"`
	Files     int64  `json:"files,omitempty" zid:"5"`
	Bytes     int64  `json:"bytes,omitempty" zid:"6"`
	Ops       int64  `json:"ops,omitempty" zid:"7"`
	OpsDone   int64  `json:"ops_done,omitempty" zid:"8"`
	BytesDone int64  `json:"bytes_done,omitempty" zid:"9"`
	FilesDone int64  `json:"files_done,omitempty" zid:"10"`
}

// RPCFrame is the request framing of RPCTransport inside an rpc_hybrid
// Message's JobSerz.
type RPCFrame struct {
	From   string `json:"from" zid:"0"`
	Method string `json:"method" zid:"1"`
	Body   []byte `json:"body" zid:"2"`
}

// CPEntry and CPSnapshot persist a file-backed MemControlPlane.
type CPEntry struct {
	Table   string `json:"table" zid:"0"`
	Key     string `json:"key" zid:"1"`
	Val     []byte `json:"val" zid:"2"`
	Version int64  `json:"version" zid:"3"`
}

type CPSnapshot struct {
	Ver     int64     `json:"ver" zid:"0"`
	Entries []CPEntry `json:"entries" zid:"1"`
}

// BriefSearchContentType: a _search request accepting it (Accept) is
// answered as a BriefSearchResp, greenpack, instead of OpenSearch JSON:
// brief's own clients (the web demo) get each hit's title, url and
// snippet, not its whole source. Any other client gets OpenSearch JSON.
const BriefSearchContentType = "application/x-greenpack"

// BriefSearchResp is a search's answer to brief's own clients.
type BriefSearchResp struct {
	TookMS        int64            `zid:"0"`
	Total         int64            `zid:"1"`
	TotalRelation string           `zid:"2"` // "eq" or "gte", as hits.total.relation
	Hits          []BriefSearchHit `zid:"3"`
}

// BriefSearchHit is one hit: its document's title and url (with the web
// demo's fallbacks: other fields, then the id and a brief:// url) and a
// snippet of its text around the query's first term, HTML-escaped with
// the query's terms in <b>.
type BriefSearchHit struct {
	Index   string  `zid:"0"`
	ID      string  `zid:"1"`
	Score   float64 `zid:"2"`
	Title   string  `zid:"3"`
	URL     string  `zid:"4"`
	Snippet string  `zid:"5"`
}

// WriteNameChunk says where a replica keeps the names of the writes of
// one request that it applied in one store transaction
// (q/<client>/<Base>/<Seq>, requests.go): the first serial of the
// request, and the seq of the first of those writes.
type WriteNameChunk struct {
	Base uint64 `json:"base" zid:"0"`
	Seq  uint64 `json:"seq" zid:"1"`
}

// WriterRec is what a replica keeps of a coordinator that names its
// writes (c/<client>): its floor, the seq of its last op here (or
// more), and where the names of its writes are kept.
type WriterRec struct {
	Floor  uint64           `json:"floor" zid:"0"`
	Last   uint64           `json:"last" zid:"1"`
	Chunks []WriteNameChunk `json:"chunks,omitempty" zid:"2"`
}
