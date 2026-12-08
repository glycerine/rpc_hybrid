package brief

import "sync/atomic"

// sourceDecodes counts the sources the shard phase decodes.
var sourceDecodes atomic.Int64

type sourceCache struct{}

var theSourceCache sourceCache

func (*sourceCache) bytes() int64 { return 0 }

// setSourceCacheBytes sets the cache's budget, returning the old one:
// not yet.
func setSourceCacheBytes(n int64) int64 { return 0 }
