package brief

import (
	"math"
	"sort"
)

// OpenSearch's percentiles and percentile_ranks are t-digests
// (TDigestState extends com.tdunning.math.stats.MergingDigest, t-digest
// 3.3, compression 100, scale function K_2, weight limit on). This is a
// port of the parts OpenSearch exercises, so that Brief answers with the
// same numbers rather than exact order statistics: the shard collects the
// values, compress()es them at the public compression, and the reduce adds
// that digest to a fresh one, which merges again at the internal
// compression (sqrt(bufferSize/size - 1) times the public one).

type tDigest struct {
	publicCompression float64
	compression       float64
	mean, weight      []float64 // the merged centroids
	totalWeight       float64
	min, max          float64
	// unmerged values
	tmpMean, tmpWeight []float64
	unmergedWeight     float64
	mergeCount         int
	bufferSize         int
}

func newTDigest(compression float64) *tDigest {
	if compression < 10 {
		compression = 10
	}
	fudge := 10.0
	if compression < 30 {
		fudge += 20
	}
	size := int(2*compression + fudge)
	buf := 5 * size
	if buf <= 2*size {
		buf = 2 * size
	}
	scale := float64(max(1, buf/size-1))
	td := &tDigest{publicCompression: compression, compression: math.Sqrt(scale) * compression,
		min: math.Inf(1), max: math.Inf(-1)}
	if float64(size) < td.compression+fudge {
		size = int(math.Ceil(td.compression + fudge))
	}
	if buf <= 2*size {
		buf = 2 * size
	}
	td.bufferSize = buf
	return td
}

// tdigestOf is OpenSearch's shard digest of xs, reduced on the
// coordinator. queried is whether the shard read the digest before the
// reduce (a terms agg ordered by it), which merges it at the internal
// compression first.
func tdigestOf(xs []float64, compression float64, queried bool) *tDigest {
	shard := newTDigest(compression)
	for _, x := range xs {
		shard.add(x, 1)
	}
	if queried {
		shard.mergeNewValues(false, shard.compression)
	}
	shard.compress()
	merged := newTDigest(compression)
	merged.addDigest(shard)
	return merged
}

func (t *tDigest) add(x, w float64) {
	if len(t.tmpMean) >= t.bufferSize-len(t.mean)-1 {
		t.mergeNewValues(false, t.compression)
	}
	t.tmpMean = append(t.tmpMean, x)
	t.tmpWeight = append(t.tmpWeight, w)
	t.unmergedWeight += w
}

func (t *tDigest) compress() { t.mergeNewValues(true, t.publicCompression) }

func (t *tDigest) mergeNewValues(force bool, compression float64) {
	if t.totalWeight == 0 && t.unmergedWeight == 0 {
		return
	}
	if force || t.unmergedWeight > 0 {
		t.merge(t.tmpMean, t.tmpWeight, t.unmergedWeight, t.mergeCount%2 == 1, compression)
		t.mergeCount++
		t.tmpMean, t.tmpWeight = nil, nil
		t.unmergedWeight = 0
	}
}

// addDigest is MergingDigest.add(List<TDigest>): the other's centroids
// merged in one pass (not alternating).
func (t *tDigest) addDigest(o *tDigest) {
	o.compress()
	m := append([]float64{}, o.mean...)
	w := append([]float64{}, o.weight...)
	total := 0.0
	for _, x := range w {
		total += x
	}
	t.merge(m, w, total, false, t.compression)
}

func (t *tDigest) merge(inMean, inWeight []float64, unmerged float64, backwards bool, compression float64) {
	inMean = append(append([]float64{}, inMean...), t.mean...)
	inWeight = append(append([]float64{}, inWeight...), t.weight...)
	n := len(inMean)
	order := make([]int, n)
	for i := range order {
		order[i] = i
	}
	sort.SliceStable(order, func(i, j int) bool { return inMean[order[i]] < inMean[order[j]] })
	t.totalWeight += unmerged
	if backwards {
		for i, j := 0, n-1; i < j; i, j = i+1, j-1 {
			order[i], order[j] = order[j], order[i]
		}
	}
	if n == 0 {
		return
	}
	mean := []float64{inMean[order[0]]}
	weight := []float64{inWeight[order[0]]}
	wSoFar := 0.0
	normalizer := compression / (4*math.Log(t.totalWeight/compression) + 24)
	kmax := func(q float64) float64 { return q * (1 - q) / normalizer }
	for i := 1; i < n; i++ {
		ix := order[i]
		last := len(mean) - 1
		proposed := weight[last] + inWeight[ix]
		q0 := wSoFar / t.totalWeight
		q2 := (wSoFar + proposed) / t.totalWeight
		addThis := proposed <= t.totalWeight*math.Min(kmax(q0), kmax(q2))
		if i == 1 || i == n-1 {
			addThis = false // the first and last centroids stay singletons
		}
		if addThis {
			weight[last] += inWeight[ix]
			mean[last] += (inMean[ix] - mean[last]) * inWeight[ix] / weight[last]
		} else {
			wSoFar += weight[last]
			mean = append(mean, inMean[ix])
			weight = append(weight, inWeight[ix])
		}
	}
	if backwards {
		for i, j := 0, len(mean)-1; i < j; i, j = i+1, j-1 {
			mean[i], mean[j] = mean[j], mean[i]
			weight[i], weight[j] = weight[j], weight[i]
		}
	}
	t.mean, t.weight = mean, weight
	if t.totalWeight > 0 {
		t.min = math.Min(t.min, mean[0])
		t.max = math.Max(t.max, mean[len(mean)-1])
	}
}

func tdWeightedAverage(x1, w1, x2, w2 float64) float64 {
	if x1 > x2 {
		x1, w1, x2, w2 = x2, w2, x1, w1
	}
	x := (x1*w1 + x2*w2) / (w1 + w2)
	return math.Max(x1, math.Min(x, x2))
}

// quantile is MergingDigest.quantile (q in [0,1]); NaN when empty.
func (t *tDigest) quantile(q float64) float64 {
	t.mergeNewValues(false, t.compression)
	mean, weight := t.mean, t.weight
	n := len(mean)
	switch n {
	case 0:
		return math.NaN()
	case 1:
		return mean[0]
	}
	total := t.totalWeight
	index := q * total
	if index < 1 {
		return t.min
	}
	if weight[0] > 1 && index < weight[0]/2 {
		return t.min + (index-1)/(weight[0]/2-1)*(mean[0]-t.min)
	}
	if index > total-1 {
		return t.max
	}
	if weight[n-1] > 1 && total-index <= weight[n-1]/2 {
		return t.max - (total-index-1)/(weight[n-1]/2-1)*(t.max-mean[n-1])
	}
	soFar := weight[0] / 2
	for i := 0; i < n-1; i++ {
		dw := (weight[i] + weight[i+1]) / 2
		if soFar+dw > index {
			leftUnit := 0.0
			if weight[i] == 1 {
				if index-soFar < 0.5 {
					return mean[i]
				}
				leftUnit = 0.5
			}
			rightUnit := 0.0
			if weight[i+1] == 1 {
				if soFar+dw-index <= 0.5 {
					return mean[i+1]
				}
				rightUnit = 0.5
			}
			z1 := index - soFar - leftUnit
			z2 := soFar + dw - index - rightUnit
			return tdWeightedAverage(mean[i], z2, mean[i+1], z1)
		}
		soFar += dw
	}
	z1 := index - total - weight[n-1]/2
	z2 := weight[n-1]/2 - z1
	return tdWeightedAverage(mean[n-1], z1, t.max, z2)
}

// cdf is MergingDigest.cdf; NaN when empty.
func (t *tDigest) cdf(x float64) float64 {
	t.mergeNewValues(false, t.compression)
	mean, weight := t.mean, t.weight
	n := len(mean)
	total := t.totalWeight
	switch {
	case n == 0:
		return math.NaN()
	case n == 1:
		width := t.max - t.min
		switch {
		case x < t.min:
			return 0
		case x > t.max:
			return 1
		case x-t.min <= width:
			return 0.5
		}
		return (x - t.min) / (t.max - t.min)
	}
	if x < t.min {
		return 0
	}
	if x > t.max {
		return 1
	}
	if x < mean[0] {
		if mean[0]-t.min > 0 {
			if x == t.min {
				return 0.5 / total
			}
			return (1 + (x-t.min)/(mean[0]-t.min)*(weight[0]/2-1)) / total
		}
		return 0
	}
	if x > mean[n-1] {
		if t.max-mean[n-1] > 0 {
			if x == t.max {
				return 1 - 0.5/total
			}
			dq := (1 + (t.max-x)/(t.max-mean[n-1])*(weight[n-1]/2-1)) / total
			return 1 - dq
		}
		return 1
	}
	soFar := 0.0
	for it := 0; it < n-1; it++ {
		if mean[it] == x {
			dw := 0.0
			for it < n && mean[it] == x {
				dw += weight[it]
				it++
			}
			return (soFar + dw/2) / total
		} else if mean[it] <= x && x < mean[it+1] {
			if mean[it+1]-mean[it] > 0 {
				leftExcl, rightExcl := 0.0, 0.0
				if weight[it] == 1 {
					if weight[it+1] == 1 {
						return (soFar + 1) / total
					}
					leftExcl = 0.5
				} else if weight[it+1] == 1 {
					rightExcl = 0.5
				}
				dw := (weight[it] + weight[it+1]) / 2
				dwNo := dw - leftExcl - rightExcl
				base := soFar + weight[it]/2 + leftExcl
				return (base + dwNo*(x-mean[it])/(mean[it+1]-mean[it])) / total
			}
			dw := (weight[it] + weight[it+1]) / 2
			return (soFar + dw) / total
		} else {
			soFar += weight[it]
		}
	}
	return 1 - 0.5/total
}
