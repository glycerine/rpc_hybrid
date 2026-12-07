package brief

// Shard split records and messages (SPLIT_DESIGN.md), serialized with
// greenpack.

//go:generate greenpack

import "time"

// TableSplit holds one SplitRec per split in progress, keyed by target.
const TableSplit = "brief-split"

// SplitRec records a split from its first step until it finishes, so
// that a retried _split of the same source into the same target resumes
// it (every step is idempotent; SPLIT_DESIGN.md §3).
type SplitRec struct {
	Source       string    `json:"source" zid:"0"`
	SourceUUID   string    `json:"source_uuid" zid:"1"`
	SourceShards int       `json:"source_shards" zid:"2"`
	Target       string    `json:"target" zid:"3"`
	TargetUUID   string    `json:"target_uuid" zid:"4"`
	TargetShards int       `json:"target_shards" zid:"5"`
	Def          []byte    `json:"def" zid:"6"`     // the target's final ES definition (esIndexDef JSON)
	Aliases      []byte    `json:"aliases" zid:"7"` // the request's aliases (JSON object)
	Started      time.Time `json:"started" zid:"8"`
	// Seeded: every child holds its documents; a resumed split only
	// finishes (clients may already write the target).
	Seeded bool `json:"seeded,omitempty" zid:"9"`
}

// SplitSeedRPC asks the node holding a source shard's primary to copy
// the shard's documents into the target (method "splitseed").
type SplitSeedRPC struct {
	Index        string `json:"index" zid:"0"` // the source index
	Shard        int    `json:"shard" zid:"1"` // the source shard
	SourceUUID   string `json:"source_uuid" zid:"2"`
	Target       string `json:"target" zid:"3"`
	TargetShards int    `json:"target_shards" zid:"4"`
	SourceShards int    `json:"source_shards" zid:"5"`
}

// SplitSeedResp reports the documents copied and the source LCP read.
type SplitSeedResp struct {
	Docs int64  `json:"docs" zid:"0"`
	LCP  uint64 `json:"lcp" zid:"1"`
}
