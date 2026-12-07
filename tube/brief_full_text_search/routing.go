// Package brief is a distributed full text search engine built on Tube
// (membership and a small control plane), rpc_hybrid (data plane), yogadb
// (per-shard document store and operation log) and bleve (per-shard
// inverted index). See ARCHITECTURE.md and DETAILED_DESIGN.md.
package brief

import (
	"encoding/binary"
	"fmt"
	"math/bits"
	"strconv"
	"strings"

	"github.com/glycerine/blake3"
)

// MaxShards bounds the shard count of one index.
const MaxShards = 1 << 16

// NodeID names a node. It is the node's Tube member name, which is stable
// across restarts.
type NodeID = string

func (k ShardKey) String() string { return k.Index + "/" + strconv.Itoa(k.Shard) }

// ParseShardKey parses the "index/shard" form produced by String.
func ParseShardKey(s string) (ShardKey, error) {
	i := strings.LastIndexByte(s, '/')
	if i <= 0 {
		return ShardKey{}, fmt.Errorf("brief: bad shard key %q", s)
	}
	n, err := strconv.Atoi(s[i+1:])
	if err != nil || n < 0 {
		return ShardKey{}, fmt.Errorf("brief: bad shard key %q", s)
	}
	return ShardKey{Index: s[:i], Shard: n}, nil
}

// ValidShardCount reports whether n is a power of two in [1, MaxShards].
func ValidShardCount(n int) bool {
	return n >= 1 && n <= MaxShards && n&(n-1) == 0
}

// ShardOf routes a key to one of n shards (n a power of two): the top
// log2(n) bits of blake3(key). Doubling n sends shard s's keys to 2s and
// 2s+1 only.
func ShardOf(routingKey string, n int) int {
	if n <= 1 {
		return 0
	}
	sum := blake3.Sum256([]byte(routingKey))
	h := binary.BigEndian.Uint64(sum[:8])
	k := bits.TrailingZeros(uint(n))
	return int(h >> (64 - k))
}

// ValidIndexName enforces Elasticsearch's index name rules: lowercase;
// not starting with _, - or +; none of \ / * ? " < > | , # : or space;
// not . or ..; at most 255 bytes.
func ValidIndexName(name string) error {
	if len(name) == 0 || len(name) > 255 {
		return fmt.Errorf("brief: index name must be 1..255 bytes")
	}
	if name == "." || name == ".." {
		return fmt.Errorf("brief: invalid index name %q: must not be '.' or '..'", name)
	}
	switch name[0] {
	case '_', '-', '+':
		return fmt.Errorf("brief: invalid index name %q: must not start with '_', '-', or '+'", name)
	}
	for _, c := range name {
		if c < 0x20 || c == 0x7f {
			return fmt.Errorf("brief: invalid index name %q: must not contain control characters", name)
		}
		if c >= 'A' && c <= 'Z' {
			return fmt.Errorf("brief: invalid index name %q: must be lowercase", name)
		}
		if strings.ContainsRune("\\/*?\"<>|,#: ", c) {
			return fmt.Errorf("brief: invalid index name %q: must not contain the following characters [ , \", *, \\, <, |, ,, >, /, ?, #, :]", name)
		}
	}
	return nil
}
