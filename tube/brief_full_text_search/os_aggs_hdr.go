package brief

import (
	"fmt"
	"math"
	"math/bits"
)

// OpenSearch's percentiles and percentile_ranks with "hdr" are
// HdrHistogram DoubleHistograms (HdrHistogram 2.2.2, auto-resizing, a
// configured highest-to-lowest value ratio of 2). This is a port of the
// parts OpenSearch exercises, so that Brief answers with the same
// numbers: the shard records every value (DoubleHistogram.recordValue,
// shifting and resizing its integer histogram as the range grows), and the
// reduce copies the shard's configuration into a fresh histogram and adds
// the shard's counts to it (AbstractInternalHDRPercentiles.reduce).
// Percentiles are getValueAtPercentile, ranks getPercentileAtOrBelowValue.

// hdrInt is HdrHistogram's AbstractHistogram + Histogram: integer values
// in exponential buckets of linear sub-buckets, with a normalizing index
// offset that shifts move instead of the counts.
type hdrInt struct {
	lowestDiscernibleValue      int64
	highestTrackableValue       int64
	digits                      int
	bucketCount                 int
	subBucketCount              int
	countsArrayLength           int
	leadingZeroCountBase        int
	subBucketHalfCountMagnitude int
	unitMagnitude               int
	subBucketHalfCount          int
	subBucketMask               int64
	unitMagnitudeMask           int64
	maxValue                    int64
	minNonZeroValue             int64
	totalCount                  int64
	counts                      []int64
	normalizingIndexOffset      int
	autoResize                  bool
	intToDouble, doubleToInt    float64
}

// hdrError is an ArrayIndexOutOfBoundsException of the histogram.
type hdrError struct{ msg string }

func (e *hdrError) Error() string { return e.msg }

func hdrFail(format string, args ...any) { panic(&hdrError{fmt.Sprintf(format, args...)}) }

func newHdrInt(lowest, highest int64, digits int) *hdrInt {
	h := &hdrInt{lowestDiscernibleValue: lowest, highestTrackableValue: highest, digits: digits,
		minNonZeroValue: math.MaxInt64, intToDouble: 1, doubleToInt: 1}
	largest := 2 * int64(math.Pow(10, float64(digits)))
	h.unitMagnitude = int(math.Log(float64(lowest)) / math.Log(2))
	h.unitMagnitudeMask = (1 << h.unitMagnitude) - 1
	subBucketCountMagnitude := int(math.Ceil(math.Log(float64(largest)) / math.Log(2)))
	h.subBucketHalfCountMagnitude = subBucketCountMagnitude - 1
	h.subBucketCount = 1 << subBucketCountMagnitude
	h.subBucketHalfCount = h.subBucketCount / 2
	h.subBucketMask = (int64(h.subBucketCount) - 1) << h.unitMagnitude
	h.establishSize(highest)
	h.leadingZeroCountBase = 64 - h.unitMagnitude - subBucketCountMagnitude
	h.counts = make([]int64, h.countsArrayLength)
	return h
}

func (h *hdrInt) establishSize(highest int64) {
	h.bucketCount = h.bucketsNeededToCoverValue(highest)
	h.countsArrayLength = (h.bucketCount + 1) * h.subBucketHalfCount
	h.highestTrackableValue = highest
}

func (h *hdrInt) bucketsNeededToCoverValue(value int64) int {
	smallestUntrackable := int64(h.subBucketCount) << h.unitMagnitude
	n := 1
	for smallestUntrackable <= value {
		if smallestUntrackable > math.MaxInt64/2 {
			return n + 1
		}
		smallestUntrackable <<= 1
		n++
	}
	return n
}

func (h *hdrInt) setRatio(intToDouble float64) {
	h.intToDouble = intToDouble
	h.doubleToInt = 1.0 / intToDouble
}

func (h *hdrInt) bucketIndex(v int64) int {
	return h.leadingZeroCountBase - bits.LeadingZeros64(uint64(v|h.subBucketMask))
}

func (h *hdrInt) subBucketIndex(v int64, bucket int) int {
	return int(uint64(v) >> uint(bucket+h.unitMagnitude))
}

func (h *hdrInt) countsArrayIndex(v int64) int {
	if v < 0 {
		hdrFail("Histogram recorded value cannot be negative.")
	}
	b := h.bucketIndex(v)
	s := h.subBucketIndex(v, b)
	return ((b + 1) << h.subBucketHalfCountMagnitude) + s - h.subBucketHalfCount
}

func (h *hdrInt) valueFromIndex(index int) int64 {
	b := (index >> h.subBucketHalfCountMagnitude) - 1
	s := (index & (h.subBucketHalfCount - 1)) + h.subBucketHalfCount
	if b < 0 {
		s -= h.subBucketHalfCount
		b = 0
	}
	return int64(s) << uint(b+h.unitMagnitude)
}

func (h *hdrInt) sizeOfEquivalentValueRange(v int64) int64 {
	return 1 << uint(h.unitMagnitude+h.bucketIndex(v))
}

func (h *hdrInt) lowestEquivalentValue(v int64) int64 {
	b := h.bucketIndex(v)
	return int64(h.subBucketIndex(v, b)) << uint(b+h.unitMagnitude)
}

func (h *hdrInt) nextNonEquivalentValue(v int64) int64 {
	return h.lowestEquivalentValue(v) + h.sizeOfEquivalentValueRange(v)
}

func (h *hdrInt) highestEquivalentValue(v int64) int64 { return h.nextNonEquivalentValue(v) - 1 }

func (h *hdrInt) normalizeIndex(index int) int {
	if h.normalizingIndexOffset == 0 {
		return index
	}
	if index > h.countsArrayLength || index < 0 {
		hdrFail("index out of covered value range")
	}
	n := index - h.normalizingIndexOffset
	if n < 0 {
		n += h.countsArrayLength
	} else if n >= h.countsArrayLength {
		n -= h.countsArrayLength
	}
	return n
}

func (h *hdrInt) countAt(index int) int64 {
	return h.rawAt(h.normalizeIndex(index))
}

func (h *hdrInt) setCountAt(index int, c int64) {
	h.rawAt(h.normalizeIndex(index))
	h.counts[h.normalizeIndex(index)] = c
}

// rawAt is counts[i], with Java's bounds check.
func (h *hdrInt) rawAt(i int) int64 {
	if i < 0 || i >= len(h.counts) {
		hdrFail("Index %d out of bounds for length %d", i, len(h.counts))
	}
	return h.counts[i]
}

// addAt is addToCountAtIndex: false when the index is outside the
// counts array (the Java's IndexOutOfBoundsException).
func (h *hdrInt) addAt(index int, c int64) bool {
	i := h.normalizeIndex(index)
	if i < 0 || i >= len(h.counts) {
		return false
	}
	h.counts[i] += c
	return true
}

func (h *hdrInt) updateMinAndMax(v int64) {
	if v > h.maxValue {
		if iv := v | h.unitMagnitudeMask; iv > h.maxValue {
			h.maxValue = iv
		}
	}
	if v < h.minNonZeroValue && v != 0 && v > h.unitMagnitudeMask {
		if iv := v &^ h.unitMagnitudeMask; iv < h.minNonZeroValue {
			h.minNonZeroValue = iv
		}
	}
}

func (h *hdrInt) getMaxValue() int64 {
	if h.maxValue == 0 {
		return 0
	}
	return h.highestEquivalentValue(h.maxValue)
}

func (h *hdrInt) getMinNonZeroValue() int64 {
	if h.minNonZeroValue == math.MaxInt64 {
		return math.MaxInt64
	}
	return h.lowestEquivalentValue(h.minNonZeroValue)
}

// record is recordCountAtValue.
func (h *hdrInt) record(v, count int64) {
	idx := h.countsArrayIndex(v)
	if !h.addAt(idx, count) {
		if !h.autoResize {
			hdrFail("value %d outside of histogram covered range.", v)
		}
		h.resize(v)
		h.addAt(h.countsArrayIndex(v), count)
		h.highestTrackableValue = h.highestEquivalentValue(h.valueFromIndex(h.countsArrayLength - 1))
	}
	h.updateMinAndMax(v)
	h.totalCount += count
}

func (h *hdrInt) resize(newHighest int64) {
	oldZero := h.normalizeIndex(0)
	oldLen := len(h.counts)
	h.establishSize(newHighest)
	delta := h.countsArrayLength - oldLen
	nc := make([]int64, h.countsArrayLength)
	copy(nc, h.counts)
	h.counts = nc
	if oldZero != 0 {
		newZero := oldZero + delta
		n := (h.countsArrayLength - delta) - oldZero
		copy(h.counts[newZero:newZero+n], h.counts[oldZero:oldZero+n])
		for i := oldZero; i < newZero; i++ {
			h.counts[i] = 0
		}
	}
}

func (h *hdrInt) normalizingIndexShift(shiftAmount int, lowestHalfBucketPopulated bool) {
	zeroCount := h.countAt(0)
	h.setCountAt(0, 0)
	preShiftZeroIndex := h.normalizeIndex(0)
	h.normalizingIndexOffset += shiftAmount
	if lowestHalfBucketPopulated {
		if shiftAmount <= 0 {
			hdrFail("Attempt to right-shift with already-recorded value counts that would underflow and lose precision")
		}
		orders := shiftAmount >> h.subBucketHalfCountMagnitude
		for from := 1; from < h.subBucketHalfCount; from++ {
			toValue := h.valueFromIndex(from) << uint(orders)
			to := h.countsArrayIndex(toValue)
			c := h.rawAt(from + preShiftZeroIndex)
			h.setCountAt(to, c)
			h.counts[from+preShiftZeroIndex] = 0
		}
	}
	h.setCountAt(0, zeroCount)
}

func (h *hdrInt) shiftValuesLeft(orders int, newRatio float64) {
	if orders == 0 || h.totalCount == h.countAt(0) {
		return
	}
	shiftAmount := orders << h.subBucketHalfCountMagnitude
	if h.countsArrayIndex(h.getMaxValue()) >= h.countsArrayLength-shiftAmount {
		hdrFail("Operation would overflow, would discard recorded value counts")
	}
	maxBefore, minBefore := h.maxValue, h.minNonZeroValue
	h.maxValue, h.minNonZeroValue = 0, math.MaxInt64
	lowestHalf := minBefore < int64(h.subBucketHalfCount)<<h.unitMagnitude
	h.normalizingIndexShift(shiftAmount, lowestHalf)
	h.updateMinAndMax(maxBefore << uint(orders))
	if minBefore < math.MaxInt64 {
		h.updateMinAndMax(minBefore << uint(orders))
	}
}

func (h *hdrInt) shiftValuesRight(orders int, newRatio float64) {
	if orders == 0 || h.totalCount == h.countAt(0) {
		return
	}
	shiftAmount := h.subBucketHalfCount * orders
	if h.countsArrayIndex(h.getMinNonZeroValue()) < shiftAmount+h.subBucketHalfCount {
		hdrFail("Operation would underflow and lose precision of already recorded value counts")
	}
	maxBefore, minBefore := h.maxValue, h.minNonZeroValue
	h.maxValue, h.minNonZeroValue = 0, math.MaxInt64
	h.normalizingIndexShift(-shiftAmount, false)
	h.updateMinAndMax(maxBefore >> uint(orders))
	if minBefore < math.MaxInt64 {
		h.updateMinAndMax(minBefore >> uint(orders))
	}
}

func (h *hdrInt) valueAtPercentile(p float64) int64 {
	req := math.Min(math.Max(math.Nextafter(p, math.Inf(-1)), 0), 100)
	countAt := javaLong(math.Ceil(req * float64(h.totalCount) / 100))
	countAt = max(countAt, 1)
	total := int64(0)
	for i := 0; i < h.countsArrayLength; i++ {
		total += h.countAt(i)
		if total >= countAt {
			v := h.valueFromIndex(i)
			if p == 0 {
				return h.lowestEquivalentValue(v)
			}
			return h.highestEquivalentValue(v)
		}
	}
	return 0
}

func (h *hdrInt) percentileAtOrBelowValue(v int64) float64 {
	if h.totalCount == 0 {
		return 100
	}
	target := min(h.countsArrayIndex(v), h.countsArrayLength-1)
	total := int64(0)
	for i := 0; i <= target; i++ {
		total += h.countAt(i)
	}
	return 100 * float64(total) / float64(h.totalCount)
}

// javaLong is Java's (long) cast of a double: truncating, saturating,
// NaN to 0.
func javaLong(f float64) int64 {
	switch {
	case math.IsNaN(f):
		return 0
	case f >= math.MaxInt64:
		return math.MaxInt64
	case f <= math.MinInt64:
		return math.MinInt64
	}
	return int64(f)
}

// hdrDouble is HdrHistogram's DoubleHistogram.
type hdrDouble struct {
	configuredRatio int64 // configuredHighestToLowestValueRatio
	lowest, highest float64
	h               *hdrInt
	autoResize      bool
}

var hdrHighestAllowedValueEver = func() float64 {
	v := 1.0
	for v < math.MaxFloat64/4 {
		v *= 2
	}
	return v
}()

func hdrContainingOrder(n int64) int { return 64 - bits.LeadingZeros64(uint64(n)) }

func hdrInternalRatio(external int64) int64 { return 1 << (hdrContainingOrder(external) + 1) }

func hdrSubBucketCount(digits int) int {
	largest := 2 * int64(math.Pow(10, float64(digits)))
	m := int(math.Ceil(math.Log(float64(largest)) / math.Log(2)))
	return int(math.Pow(2, float64(m)))
}

// newHdrDouble is new DoubleHistogram(digits): ratio 2, auto-resizing.
func newHdrDouble(digits int) *hdrDouble {
	return newHdrDoubleWith(2, digits, nil)
}

// newHdrDoubleWith is the private constructor; like (with mimic) a copy of
// the source integer histogram's configuration, empty.
func newHdrDoubleWith(ratio int64, digits int, like *hdrInt) *hdrDouble {
	internal := hdrInternalRatio(ratio)
	integerRange := int64(hdrSubBucketCount(digits)/2) * internal
	var h *hdrInt
	if like == nil {
		h = newHdrInt(1, integerRange-1, digits)
	} else {
		h = newHdrInt(like.lowestDiscernibleValue, like.highestTrackableValue, digits)
		h.autoResize = like.autoResize
	}
	d := &hdrDouble{configuredRatio: ratio, h: h, autoResize: true}
	initial := math.Pow(2, 800)
	d.setRange(initial, initial*float64(hdrInternalRatio(ratio)))
	return d
}

func (d *hdrDouble) setRange(lowest, highest float64) {
	d.lowest, d.highest = lowest, highest
	d.h.setRatio(lowest / float64(d.h.subBucketHalfCount))
}

// copyConfig is new DoubleHistogram(source).
func (d *hdrDouble) copyConfig() *hdrDouble {
	c := newHdrDoubleWith(d.configuredRatio, d.h.digits, d.h)
	c.autoResize = d.autoResize
	c.setRange(d.lowest, d.highest)
	return c
}

func (d *hdrDouble) record(v float64, count int64) {
	for throws := 0; ; throws++ {
		if v < d.lowest || v >= d.highest {
			d.autoAdjust(v)
		}
		ok := func() (ok bool) {
			defer func() {
				if r := recover(); r != nil {
					if _, isHdr := r.(*hdrError); !isHdr || throws >= 64 {
						panic(r)
					}
				}
			}()
			d.h.record(javaLong(v*d.h.doubleToInt), count)
			return true
		}()
		if ok {
			return
		}
	}
}

func (d *hdrDouble) autoAdjust(v float64) {
	if v == 0 {
		return
	}
	defer func() {
		if r := recover(); r != nil {
			e, ok := r.(*hdrError)
			if !ok {
				panic(r)
			}
			hdrFail("The value %s is out of bounds for histogram, current covered range [%s, %s) cannot be extended any further.\nCaused by: java.lang.ArrayIndexOutOfBoundsException: %s",
				javaDouble(v), javaDouble(d.lowest), javaDouble(d.highest), e.msg)
		}
	}()
	if v < d.lowest {
		if v < 0 {
			hdrFail("Negative values cannot be recorded")
		}
		for v < d.lowest {
			d.shiftRangeRight(d.cappedOrder(math.Ceil(d.lowest/v) - 1))
		}
	} else if v >= d.highest {
		if v > hdrHighestAllowedValueEver {
			hdrFail("Values above %s cannot be recorded", javaDouble(hdrHighestAllowedValueEver))
		}
		for v >= d.highest {
			d.shiftRangeLeft(d.cappedOrder(math.Ceil((v+ulp(v))/d.highest) - 1))
		}
	}
}

func ulp(x float64) float64 {
	x = math.Abs(x)
	return math.Nextafter(x, math.Inf(1)) - x
}

func (d *hdrDouble) cappedOrder(x float64) int {
	if x > float64(d.configuredRatio) {
		return int(math.Log(float64(d.configuredRatio)) / math.Log(2))
	}
	if x > math.Pow(2, 50) {
		return 50
	}
	return hdrContainingOrder(javaLong(math.Ceil(x)))
}

// tryShift runs a shift, reporting the histogram's exception.
func tryShift(f func()) (err *hdrError) {
	defer func() {
		if r := recover(); r != nil {
			e, ok := r.(*hdrError)
			if !ok {
				panic(r)
			}
			err = e
		}
	}()
	f()
	return nil
}

func (d *hdrDouble) shiftRangeRight(orders int) {
	newLowest, newHighest := d.lowest, d.highest
	defer func() { d.setRange(newLowest, newHighest) }()
	mult := 1.0 / float64(int64(1)<<uint(orders))
	d.highest *= mult
	newRatio := d.h.intToDouble * mult
	if d.h.totalCount > d.h.countAt(0) {
		if e := tryShift(func() { d.h.shiftValuesLeft(orders, newRatio) }); e != nil {
			d.handleShiftException(orders, e)
			newHighest /= mult
			d.h.shiftValuesLeft(orders, newRatio)
		}
	}
	newLowest *= mult
	newHighest *= mult
}

func (d *hdrDouble) shiftRangeLeft(orders int) {
	newLowest, newHighest := d.lowest, d.highest
	defer func() { d.setRange(newLowest, newHighest) }()
	mult := float64(int64(1) << uint(orders))
	newRatio := d.h.intToDouble * mult
	d.lowest *= mult
	if d.h.totalCount > d.h.countAt(0) {
		if e := tryShift(func() { d.h.shiftValuesRight(orders, newRatio) }); e != nil {
			d.handleShiftException(orders, e)
			newLowest /= mult
		} else {
			newLowest *= mult
			newHighest *= mult
		}
	}
	newLowest *= mult
	newHighest *= mult
}

func (d *hdrDouble) handleShiftException(orders int, e *hdrError) {
	if !d.autoResize {
		hdrFail("Value outside of histogram covered range.\nCaused by: java.lang.ArrayIndexOutOfBoundsException: %s", e.msg)
	}
	cur := hdrContainingOrder(d.h.highestTrackableValue)
	next := orders + cur
	if next > 63 {
		hdrFail("Cannot resize histogram covered range beyond (1L << 63) / (1L << %d) - 1.\nCaused by: java.lang.ArrayIndexOutOfBoundsException: %s", d.h.subBucketHalfCountMagnitude, e.msg)
	}
	newHighest := (int64(1) << uint(next)) - 1
	d.h.resize(newHighest)
	d.h.highestTrackableValue = newHighest
	d.configuredRatio <<= uint(orders)
}

// add is DoubleHistogram.add.
func (d *hdrDouble) add(o *hdrDouble) {
	for i := 0; i < o.h.countsArrayLength; i++ {
		if c := o.h.countAt(i); c > 0 {
			d.record(float64(o.h.valueFromIndex(i))*o.h.intToDouble, c)
		}
	}
}

func (d *hdrDouble) valueAtPercentile(p float64) float64 {
	return float64(d.h.valueAtPercentile(p)) * d.h.intToDouble
}

func (d *hdrDouble) percentileAtOrBelowValue(v float64) float64 {
	return d.h.percentileAtOrBelowValue(javaLong(v * d.h.doubleToInt))
}

// hdrOf is OpenSearch's reduced HDR state of xs: the shard's histogram
// copied into the coordinator's. err is the histogram's exception.
func hdrOf(xs []float64, digits int) (merged *hdrDouble, err *hdrError) {
	defer func() {
		if r := recover(); r != nil {
			e, ok := r.(*hdrError)
			if !ok {
				panic(r)
			}
			merged, err = nil, e
		}
	}()
	shard := newHdrDouble(digits)
	for _, x := range xs {
		shard.record(x, 1)
	}
	merged = shard.copyConfig()
	merged.add(shard)
	return merged, nil
}

// hdrCall runs f, turning the histogram's exception into an error.
func hdrCall(f func()) (err *hdrError) { return tryShift(f) }

// hdrPercentiles parses a percentiles body's "hdr" method and returns its
// per-key value function (nil, nil when the body uses t-digest).
func hdrPercentiles(typ string, body map[string]any, xs []float64) (func(float64) (any, error), error) {
	hv, ok := body["hdr"]
	if !ok || hv == nil {
		return nil, nil
	}
	if _, td := body["tdigest"]; td {
		return nil, causedBy(esErr(400, "x_content_parse_exception", "Failed to build [%s] after last required field arrived", typ),
			esErr(400, "illegal_argument_exception", "Only one percentiles method should be declared."))
	}
	hm, _ := hv.(map[string]any)
	digits := 3
	if v, ok := hm["number_of_significant_value_digits"]; ok {
		f, ok := numVal(v)
		if !ok || f < 0 || f > 5 {
			return nil, causedBy(esErr(400, "x_content_parse_exception", "[%s] failed to parse field [hdr]", typ),
				causedBy(esErr(400, "x_content_parse_exception", "[hdr] failed to parse field [number_of_significant_value_digits]"),
					esErr(400, "illegal_argument_exception", "[numberOfSignificantValueDigits] must be between 0 and 5")))
		}
		digits = int(f)
	}
	merged, herr := hdrOf(xs, digits)
	if herr != nil {
		return nil, shardFailure("query", esErr(500, "array_index_out_of_bounds_exception", "%s", herr.msg))
	}
	return func(p float64) (any, error) {
		if merged.h.totalCount == 0 {
			return nil, nil
		}
		if typ == "percentiles" {
			return merged.valueAtPercentile(p), nil
		}
		var r float64
		if e := hdrCall(func() { r = merged.percentileAtOrBelowValue(p) }); e != nil {
			return nil, esErr(500, "array_index_out_of_bounds_exception", "%s", e.msg)
		}
		return math.Max(0, math.Min(100, r)), nil
	}, nil
}

// shardFailure is OpenSearch's search_phase_execution_exception for an
// exception every shard (or the reduce) threw, with the cause's status.
func shardFailure(phase string, cause *esError) *esError {
	reason := "all shards failed"
	if phase == "fetch" {
		reason = ""
	}
	return causedBy(esErr(cause.Status, "search_phase_execution_exception", "%s", reason).
		with("phase", phase).with("grouped", true).with("failed_shards", []any{}), cause)
}

// causedBy sets e's caused_by.
func causedBy(e, cause *esError) *esError {
	e.Cause = cause
	return e
}
