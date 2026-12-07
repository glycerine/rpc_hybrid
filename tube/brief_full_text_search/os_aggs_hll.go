package brief

import (
	"encoding/binary"
	"math"
	"math/bits"
	"net/netip"
	"strconv"
)

// OpenSearch's cardinality aggregation is HyperLogLog++
// (search/aggregations/metrics: HyperLogLogPlusPlus, AbstractHyperLogLog,
// AbstractLinearCounting). This is a port of it, so that Brief answers
// with the same counts, above precision_threshold too.
//
// Each value is hashed to 64 bits (hllHash). A sketch starts as linear
// counting: a set of the hashes encoded on 32 bits (encodeHash keeps the
// top 25 bits and, when the bits below the register index are zero, the
// run length the HyperLogLog would see). Once the set holds more than
// 3/4 of 2^p/4 entries it is replaced by 2^p HyperLogLog registers, each
// the maximum run length of the hashes indexed there (upgradeToHll), and
// later hashes go straight to the registers.
//
// The shards each fill a sketch and InternalCardinality.reduce merges them
// into a fresh one: the encoded hashes of a linear-counting shard are
// added one by one (upgrading at the same threshold), and the registers of
// a HyperLogLog shard are max-ed in (upgrading first). Both end in the
// state one sketch over all the values reaches: linear counting with the
// union of the encoded hashes while that union is at most the threshold,
// else registers holding, per index, the maximum run length over every
// hash (collect and collectEncoded give a hash the same register and run
// length). So Brief, which aggregates at the coordinator over every
// matching document, feeds a single sketch.

// hllPLinear is AbstractLinearCounting.P2 (and AbstractHyperLogLog.P2):
// the precision of the encoded hashes.
const hllPLinear = 25

// hllBiasK is AbstractHyperLogLog.BIAS_K.
const hllBiasK = 6

// hllDefaultPrecision is HyperLogLogPlusPlus.DEFAULT_PRECISION, used
// when precision_threshold is not given.
const hllDefaultPrecision = 14

// hllPrecisionFromThreshold is HyperLogLogPlusPlus.precisionFromThreshold:
// the precision whose linear-counting hash table holds count entries at
// a 0.75 load factor (a float in Java: count / 0.75f is float division).
func hllPrecisionFromThreshold(count int64) int {
	entries := int64(math.Ceil(float64(float32(count) / float32(0.75))))
	p := packedBitsRequired(entries * 4)
	return min(max(p, 4), 18)
}

// packedBitsRequired is Lucene's PackedInts.bitsRequired for a
// non-negative value.
func packedBitsRequired(v int64) int {
	return max(1, 64-bits.LeadingZeros64(uint64(v)))
}

// hllpp is one HyperLogLogPlusPlus bucket.
type hllpp struct {
	p, m    int
	alphaMM float64
	// lcThreshold is LinearCounting.threshold: the set's most entries.
	lcThreshold int
	lc          map[int32]struct{} // the encoded hashes; nil once regs
	regs        []byte             // the HyperLogLog run lengths
}

func newHLLPP(p int) *hllpp {
	m := 1 << p
	var alpha float64
	switch p {
	case 4:
		alpha = 0.673
	case 5:
		alpha = 0.697
	default:
		alpha = 0.7213 / (1 + 1.079/float64(m))
	}
	capacity := m / 4 // the table is the registers' bytes as ints
	return &hllpp{
		p: p, m: m,
		alphaMM:     alpha * float64(m) * float64(m),
		lcThreshold: int(float32(capacity) * float32(0.75)),
		lc:          map[int32]struct{}{},
	}
}

// collect is HyperLogLogPlusPlus.collect.
func (h *hllpp) collect(hash uint64) {
	if h.regs != nil {
		h.addRunLen(int(hash>>(64-h.p)), hllRunLen(hash, h.p))
		return
	}
	h.lc[hllEncodeHash(hash, h.p)] = struct{}{}
	if len(h.lc) > h.lcThreshold {
		h.upgradeToHll()
	}
}

// upgradeToHll is HyperLogLogPlusPlus.upgradeToHll: the set's hashes go
// to fresh registers by AbstractHyperLogLog.collectEncoded.
func (h *hllpp) upgradeToHll() {
	h.regs = make([]byte, h.m)
	for e := range h.lc {
		h.addRunLen(hllDecodeIndex(e, h.p), hllDecodeRunLen(e, h.p))
	}
	h.lc = nil
}

func (h *hllpp) addRunLen(register, runLen int) {
	if byte(runLen) > h.regs[register] {
		h.regs[register] = byte(runLen)
	}
}

// cardinality is HyperLogLogPlusPlus.cardinality: linear counting at the
// encoded hashes' precision, or AbstractHyperLogLog.cardinality.
func (h *hllpp) cardinality() int64 {
	if h.regs == nil {
		const m = int64(1) << hllPLinear
		return hllLinearCounting(m, m-int64(len(h.lc)))
	}
	inverseSum := 0.0
	zeros := 0
	for _, runLen := range h.regs {
		inverseSum += 1. / float64(int64(1)<<runLen)
		if runLen == 0 {
			zeros++
		}
	}
	e1 := h.alphaMM / inverseSum
	e2 := e1
	if e1 <= float64(5*h.m) {
		e2 = e1 - h.estimateBias(e1)
	}
	var est int64
	if zeros != 0 {
		est = hllLinearCounting(int64(h.m), int64(zeros))
	} else {
		est = javaRound(e2)
	}
	if est <= hllThresholds[h.p-4] {
		return est
	}
	return javaRound(e2)
}

// estimateBias is AbstractHyperLogLog.estimateBias, as written: the
// weights of the nearest raw estimates (by 1/distance), stopping at the
// first that is no nearer than the one BIAS_K before it.
func (h *hllpp) estimateBias(e float64) float64 {
	raw := hllRawEstimateData[h.p-4]
	bias := hllBiasData[h.p-4]
	var weights [hllBiasK]float64
	index := len(bias) - hllBiasK
	for i := range raw {
		w := 1.0 / math.Abs(raw[i]-e)
		j := i % hllBiasK
		if math.IsInf(w, 0) {
			return bias[i]
		} else if weights[j] >= w {
			index = i - hllBiasK
			break
		}
		weights[j] = w
	}
	weightSum, biasSum := 0.0, 0.0
	for i, j := 0, index; i < hllBiasK; i, j = i+1, j+1 {
		w := weights[i]
		b := bias[j]
		biasSum += float64(w * b) // no fused multiply-add: Java rounds w*b
		weightSum += w
	}
	return biasSum / weightSum
}

// hllLinearCounting is AbstractCardinalityAlgorithm.linearCounting.
func hllLinearCounting(m, v int64) int64 {
	return javaRound(float64(float64(m) * math.Log(float64(m)/float64(v))))
}

// javaRound is Java's Math.round(double): the nearest long, ties up.
func javaRound(x float64) int64 {
	if math.IsNaN(x) {
		return 0
	}
	f := math.Floor(x)
	if x-f >= 0.5 {
		f++
	}
	return javaLong(f)
}

// hllRunLen is AbstractHyperLogLog.runLen: one more than the leading zeros
// after the p index bits.
func hllRunLen(hash uint64, p int) int {
	return 1 + min(bits.LeadingZeros64(hash<<p), 64-p)
}

// hllEncodeHash is AbstractLinearCounting.encodeHash.
func hllEncodeHash(hash uint64, p int) int32 {
	e := hash >> (64 - hllPLinear)
	var encoded uint64
	if e&(1<<(hllPLinear-p)-1) == 0 {
		runLen := 1 + min(bits.LeadingZeros64(hash<<hllPLinear), 64-hllPLinear)
		encoded = e<<7 | uint64(runLen)<<1 | 1
	} else {
		encoded = e << 1
	}
	return int32(uint32(encoded))
}

// hllDecodeRunLen is AbstractHyperLogLog.decodeRunLen.
func hllDecodeRunLen(encoded int32, p int) int {
	u := uint32(encoded)
	if u&1 == 1 {
		return int((u>>1)&0x3F) + hllPLinear - p
	}
	return 1 + bits.LeadingZeros32(u<<(31+p-hllPLinear))
}

// hllDecodeIndex is AbstractHyperLogLog.decodeIndex.
func hllDecodeIndex(encoded int32, p int) int {
	u := uint32(encoded)
	var index uint32
	if u&1 == 1 {
		index = u >> 7
	} else {
		index = u >> 1
	}
	return int(index >> (hllPLinear - p))
}

// hllHash is the hash CardinalityAggregator's collectors give a doc value
// (MurmurHash3Values), f the field it came from (nil for a script or an
// unmapped field):
//   - BitMixer.mix64 of the long for integer-valued numeric fields: long,
//     integer, short, byte, boolean as 0/1, date and date_nanos in millis
//     (NanoSecondFieldData.getLongValues truncates the nanos);
//   - BitMixer.mix64 of Double.doubleToLongBits for floating-point and
//     unsigned_long fields, of the double the doc values give: float and
//     half_float widened, scaled_float the scaled long times the inverse
//     factor;
//   - the h1 half of MurmurHash3.hash128, seed 0, of the doc value's bytes
//     for everything else: the UTF-8 of a keyword, the 16-byte
//     InetAddressPoint encoding of an ip, the string a script's value
//     renders as.
func hllHash(f *esField, v any) (uint64, bool) {
	typ := ""
	if f != nil {
		typ = f.Type
	}
	switch typ {
	case "long", "integer", "short", "byte", "date", "date_nanos", "boolean":
		if x, ok := numVal(v); ok {
			return mix64(uint64(javaLong(x))), true
		}
		return 0, false
	case "double", "unsigned_long", "float", "half_float", "scaled_float":
		x, ok := numVal(v)
		if !ok {
			return 0, false
		}
		switch typ {
		case "float":
			x = float64(float32(x))
		case "half_float":
			x = halfFloat(float32(x))
		case "scaled_float":
			sf, _ := numVal(f.Raw["scaling_factor"])
			// float64(...) rounds the product before javaRound sees it:
			// once javaRound is inlined, arm64 would otherwise fuse
			// x*sf into its x-floor(x) (FNMSUBD), rounding once where
			// Java rounds twice, and hash a different double (the
			// card_sf_pt50 golden failed on an M5)
			x = float64(javaRound(float64(x*sf))) * (1 / sf)
		}
		return mix64(javaDoubleBits(x)), true
	case "ip":
		if a, err := netip.ParseAddr(scalarString(v)); err == nil {
			b := a.Unmap().As16()
			return murmur3H1(b[:]), true
		}
		return 0, false
	case "":
		// a script's values: OpenSearch hashes them as bytes, the
		// strings Java renders them as
		switch x := v.(type) {
		case string:
			return murmur3H1([]byte(x)), true
		case bool:
			return murmur3H1([]byte(strconv.FormatBool(x))), true
		case nil:
			return 0, false
		}
		if x, ok := numVal(v); ok {
			s := javaDouble(x)
			if x == math.Trunc(x) && math.Abs(x) < 1<<63 {
				s = strconv.FormatInt(int64(x), 10) // a long, most likely
			}
			return murmur3H1([]byte(s)), true
		}
	}
	return murmur3H1([]byte(scalarString(v))), true
}

// javaDoubleBits is Double.doubleToLongBits: NaNs collapse to one.
func javaDoubleBits(x float64) uint64 {
	if math.IsNaN(x) {
		return 0x7ff8000000000000
	}
	return math.Float64bits(x)
}

// halfFloat is x rounded to the nearest binary16 (ties to even), as
// Lucene's HalfFloatPoint stores it, read back as a double.
func halfFloat(x float32) float64 {
	d := float64(x)
	if math.IsNaN(d) || math.IsInf(d, 0) || d == 0 {
		return d
	}
	a := math.Abs(d)
	_, exp := math.Frexp(a) // a = frac * 2^exp, frac in [0.5, 1)
	e := max(exp-1, -14)    // the binade; subnormals share the lowest
	ulp := math.Ldexp(1, e-10)
	r := math.RoundToEven(a/ulp) * ulp
	if r > 65504 {
		r = math.Inf(1)
	}
	return math.Copysign(r, d)
}

// mix64 is OpenSearch's BitMixer.mix64.
func mix64(z uint64) uint64 {
	z = (z ^ z>>32) * 0x4cd6944c5cc20b6d
	z = (z ^ z>>29) * 0xfc12c5b19d3259e9
	return z ^ z>>32
}

// murmur3H1 is the h1 half of OpenSearch's MurmurHash3.hash128 with seed 0
// (MurmurHash3 x64 128).
func murmur3H1(key []byte) uint64 {
	const c1, c2 = 0x87c37b91114253d5, 0x4cf5ad432745937f
	var h1, h2 uint64
	n := len(key)
	i := 0
	for ; i+16 <= n; i += 16 {
		k1 := binary.LittleEndian.Uint64(key[i:])
		k2 := binary.LittleEndian.Uint64(key[i+8:])
		k1 *= c1
		k1 = bits.RotateLeft64(k1, 31)
		k1 *= c2
		h1 ^= k1
		h1 = bits.RotateLeft64(h1, 27)
		h1 += h2
		h1 = h1*5 + 0x52dce729
		k2 *= c2
		k2 = bits.RotateLeft64(k2, 33)
		k2 *= c1
		h2 ^= k2
		h2 = bits.RotateLeft64(h2, 31)
		h2 += h1
		h2 = h2*5 + 0x38495ab5
	}
	tail := key[i:]
	var k1, k2 uint64
	for j := len(tail) - 1; j >= 8; j-- {
		k2 ^= uint64(tail[j]) << (8 * (j - 8))
	}
	if len(tail) > 8 {
		k2 *= c2
		k2 = bits.RotateLeft64(k2, 33)
		k2 *= c1
		h2 ^= k2
	}
	for j := min(len(tail), 8) - 1; j >= 0; j-- {
		k1 ^= uint64(tail[j]) << (8 * j)
	}
	if len(tail) > 0 {
		k1 *= c1
		k1 = bits.RotateLeft64(k1, 31)
		k1 *= c2
		h1 ^= k1
	}
	h1 ^= uint64(n)
	h2 ^= uint64(n)
	h1 += h2
	h2 += h1
	h1 = murmurFmix(h1)
	h2 = murmurFmix(h2)
	return h1 + h2
}

func murmurFmix(k uint64) uint64 {
	k ^= k >> 33
	k *= 0xff51afd7ed558ccd
	k ^= k >> 33
	k *= 0xc4ceb9fe1a85ec53
	k ^= k >> 33
	return k
}
