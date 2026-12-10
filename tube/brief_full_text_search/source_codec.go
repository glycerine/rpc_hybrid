package brief

import (
	"fmt"
	"strconv"
	"strings"

	"github.com/klauspost/compress/s2"
	"github.com/klauspost/compress/zstd"
)

// Sources are stored compressed, in v/<seq> (putSource, loadSource).
// ShardConfig.SourceCodec picks the codec a shard writes with:
//
//	"zstd:NN"  zstd at level NN (1-22, as the zstd command line; klauspost
//	           maps it to its nearest level), one frame per source
//	"s2"       S2, block format
//
// "" is defaultSourceCodec. Each record's yogadb value type names the
// codec it was written with (vtyp*), so reads need no setting.
const defaultSourceCodec = "zstd:07"

// value types of v/ records: the codec of the source they hold
const (
	vtypS2   = 1
	vtypZstd = 2
)

// sourceCodec compresses the sources a shard writes, one at a time
// (under its mu): a zstd codec has an encoder of its own, run on the
// caller's goroutine. klauspost's shared encoder (concurrency
// GOMAXPROCS) allocated twice an 8 MB source's size on each call and
// compressed small sources a quarter as fast; this one allocates nothing
// once warm. A 1 MB window and lower-memory mode bound what it keeps
// (about 2.4 MB), and cost no ratio on brief's files.
type sourceCodec struct {
	vtyp uint64
	zenc *zstd.Encoder // vtypZstd
}

// parseSourceCodec is a new codec of the name ("" the default).
func parseSourceCodec(name string) (*sourceCodec, error) {
	if name == "" {
		name = defaultSourceCodec
	}
	if name == "s2" {
		return &sourceCodec{vtyp: vtypS2}, nil
	}
	lv, ok := strings.CutPrefix(name, "zstd:")
	n, err := strconv.Atoi(lv)
	if !ok || err != nil || n < 1 || n > 22 {
		return nil, fmt.Errorf("brief: source codec %q: want s2 or zstd:NN, NN 1-22", name)
	}
	e, err := zstd.NewWriter(nil, zstd.WithEncoderLevel(zstd.EncoderLevelFromZstd(n)),
		zstd.WithEncoderConcurrency(1), zstd.WithWindowSize(1<<20), zstd.WithLowerEncoderMem(true))
	if err != nil {
		return nil, err
	}
	return &sourceCodec{vtyp: vtypZstd, zenc: e}, nil
}

// close releases the codec's encoder.
func (c *sourceCodec) close() {
	if c != nil && c.zenc != nil {
		c.zenc.Close()
	}
}

// maxCodecScratch: the largest compressor scratch a shard keeps between
// writes (Shard.cbuf).
const maxCodecScratch = 32 << 20

// compress is src compressed, in a buffer of its own just the
// compressed size, and its value type. The codec writes into *scratch
// first (the shard's cbuf: writes run one at a time, under s.mu), which
// keeps the buffer for the next write unless it is over
// maxCodecScratch: S2 wants room for its worst case, more than src.
func (c *sourceCodec) compress(src []byte, scratch *[]byte) ([]byte, uint64) {
	var own []byte
	if scratch == nil {
		scratch = &own
	}
	var enc []byte
	switch c.vtyp {
	case vtypS2:
		need := s2.MaxEncodedLen(len(src))
		if need < 0 {
			need = len(src) + len(src)/4 + 64
		}
		if cap(*scratch) < need {
			*scratch = make([]byte, need)
		}
		enc = s2.Encode((*scratch)[:need], src)
	default:
		enc = c.zenc.EncodeAll(src, (*scratch)[:0])
		if cap(enc) > cap(*scratch) {
			*scratch = enc[:0]
		}
	}
	out := append([]byte(nil), enc...)
	if cap(*scratch) > maxCodecScratch {
		*scratch = nil
	}
	return out, c.vtyp
}

// zstdDecoder decodes every zstd source (DecodeAll is safe for
// concurrent use). It is made when the package is, not at its first
// use: a decoder made by a test inside a synctest bubble keeps that
// bubble's channels, and decoding outside the bubble is then a fatal
// error (TestSynctest_ZstdDecoderInAndOutOfABubble). A new decoder
// holds no buffers until it decodes.
var zstdDecoder = func() *zstd.Decoder {
	d, err := zstd.NewReader(nil)
	if err != nil {
		panic(err)
	}
	return d
}()

// decompressSource is the source in a v/ record of value type vtyp.
func decompressSource(b []byte, vtyp uint64) ([]byte, error) {
	switch vtyp {
	case vtypS2:
		return s2.Decode(nil, b)
	case vtypZstd:
		return zstdDecoder.DecodeAll(b, nil)
	}
	return nil, fmt.Errorf("source record of unknown codec (value type %d)", vtyp)
}
