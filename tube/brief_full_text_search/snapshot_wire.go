package brief

// Wire messages of snapshots (DETAILED_DESIGN §21.3).

//go:generate greenpack

// Ops of SnapShardRPC.
const (
	SnapOpen  = 0
	SnapPage  = 1
	SnapClose = 2
)

// SnapShardRPC drives one shard's snapshot session on its primary (method
// "snapshot_shard"): open at S = GCP, then pages of the docs as of S in id
// order, then close.
type SnapShardRPC struct {
	Shard    ShardKey `json:"shard" zid:"0"`
	Op       int      `json:"op" zid:"1"`
	Session  string   `json:"session,omitempty" zid:"2"`
	After    string   `json:"after,omitempty" zid:"3"`
	MaxBytes int      `json:"max_bytes,omitempty" zid:"4"`
}

// SnapShardResp answers SnapShardRPC.
type SnapShardResp struct {
	Session string   `json:"session,omitempty" zid:"0"`
	Seq     uint64   `json:"seq" zid:"1"` // the session's point S
	UUID    string   `json:"uuid,omitempty" zid:"2"`
	Docs    []DocRec `json:"docs,omitempty" zid:"3"` // the page, as of S, in id order
	More    bool     `json:"more,omitempty" zid:"4"`
	Last    string   `json:"last,omitempty" zid:"5"` // the page covers ids up to Last (when More)
}
