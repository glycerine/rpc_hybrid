package brief

import (
	"fmt"
	"math"
	"math/rand"
	"strings"
)

// The deprecated moving_avg pipeline (MovAvgPipelineAggregator), which
// OpenSearch still accepts, with its models (simple, linear, ewma, holt,
// holt_winters), predictions and simulated-annealing minimization, and
// the Holt-Winters forecast moving_fn's MovingFunctions.holtWinters
// shares (MovingFunctions.holtWintersForecast).

type movAvgModel struct {
	kind               string
	alpha, beta, gamma float64
	period             int
	mult, pad          bool
}

func (m movAvgModel) canBeMinimized() bool {
	return m.kind == "ewma" || m.kind == "holt" || m.kind == "holt_winters"
}

func (m movAvgModel) hasValue(n int) bool {
	if m.kind == "holt_winters" {
		return n >= m.period*2
	}
	return n > 0
}

func (m movAvgModel) padding() float64 {
	if m.mult && m.pad {
		return 0.0000000001
	}
	return 0
}

// predict is MovAvgModel.predict: n forecasts from values.
func (m movAvgModel) predict(values []float64, n int) ([]float64, error) {
	if len(values) == 0 {
		return nanForecasts(n), nil
	}
	switch m.kind {
	case "holt":
		return holtForecast(values, m.alpha, m.beta, n), nil
	case "holt_winters":
		return holtWintersForecast(values, m.alpha, m.beta, m.gamma, m.period, m.padding(), m.mult, n)
	}
	v, err := m.next(values)
	out := make([]float64, n)
	for i := range out {
		out[i] = v
	}
	return out, err
}

// next is the model's value for the bucket after values.
func (m movAvgModel) next(values []float64) (float64, error) {
	switch m.kind {
	case "simple":
		return mfUnweightedAvg(values), nil
	case "linear":
		return mfLinearWeightedAvg(values), nil
	case "ewma":
		return mfEwma(values, m.alpha), nil
	case "holt":
		if len(values) == 0 {
			return math.NaN(), nil
		}
		return holtForecast(values, m.alpha, m.beta, 1)[0], nil
	}
	r, err := holtWintersForecast(values, m.alpha, m.beta, m.gamma, m.period, m.padding(), m.mult, 1)
	if err != nil {
		return 0, err
	}
	return r[0], nil
}

// neighbor is neighboringModel: one coefficient replaced at random.
func (m movAvgModel) neighbor() movAvgModel {
	v := rand.Float64()
	switch m.kind {
	case "ewma":
		m.alpha = v
	case "holt":
		if int(rand.Float64()*2) == 0 {
			m.alpha = v
		} else {
			m.beta = v
		}
	case "holt_winters":
		switch int(rand.Float64() * 3) {
		case 0:
			m.alpha = v
		case 1:
			m.beta = v
		default:
			m.gamma = v
		}
	}
	return m
}

func nanForecasts(n int) []float64 {
	out := make([]float64, n)
	for i := range out {
		out[i] = math.NaN()
	}
	return out
}

func mfUnweightedAvg(values []float64) float64 {
	avg, n := 0.0, 0
	for _, v := range values {
		if !math.IsNaN(v) {
			avg += v
			n++
		}
	}
	if n == 0 {
		return math.NaN()
	}
	return avg / float64(n)
}

func mfLinearWeightedAvg(values []float64) float64 {
	avg := 0.0
	total, cur := int64(1), int64(1)
	for _, v := range values {
		if !math.IsNaN(v) {
			avg += v * float64(cur)
			total += cur
			cur++
		}
	}
	if total == 1 {
		return math.NaN()
	}
	return avg / float64(total)
}

func mfEwma(values []float64, alpha float64) float64 {
	avg, first := math.NaN(), true
	for _, v := range values {
		if !math.IsNaN(v) {
			if first {
				avg, first = v, false
			} else {
				avg = v*alpha + avg*(1-alpha)
			}
		}
	}
	return avg
}

// holtForecast is MovingFunctions.holtForecast.
func holtForecast(values []float64, alpha, beta float64, n int) []float64 {
	var s, lastS, b, lastB float64
	counter := 0
	for _, v := range values {
		if math.IsNaN(v) {
			continue
		}
		if counter == 0 {
			s, b = v, 0
		} else {
			s = alpha*v + (1-alpha)*(lastS+lastB)
			b = beta*(s-lastS) + (1-beta)*lastB
		}
		counter++
		lastS, lastB = s, b
	}
	if counter == 0 {
		return nanForecasts(n)
	}
	out := make([]float64, n)
	for i := range out {
		out[i] = s + float64(i)*b
	}
	return out
}

// hwError is an exception holtWintersForecast throws: its Java class and
// message.
type hwError struct{ class, msg string }

func (e *hwError) Error() string { return e.msg }

// holtWintersForecast is MovingFunctions.holtWintersForecast.
func holtWintersForecast(values []float64, alpha, beta, gamma float64, period int, padding float64, mult bool, n int) ([]float64, error) {
	if len(values) < period*2 {
		return nil, &hwError{"illegal_argument_exception", fmt.Sprintf("Holt-Winters aggregation requires at least (2 * period == 2 * %d == %d) data-points to function.  Only [%d] were provided.", period, 2*period, len(values))}
	}
	oob := func(i int) error {
		return &hwError{"array_index_out_of_bounds_exception", fmt.Sprintf("Index %d out of bounds for length %d", i, len(values))}
	}
	var s, lastS, b, lastB float64
	seasonal := make([]float64, len(values))
	vs := make([]float64, len(values))
	counter := 0
	for _, v := range values {
		if !math.IsNaN(v) {
			vs[counter] = v + padding
			counter++
		}
	}
	if counter == 0 {
		return nanForecasts(n), nil
	}
	for i := 0; i < period; i++ {
		if i+period >= len(vs) {
			return nil, oob(i + period)
		}
		s += vs[i]
		b += (vs[i+period] - vs[i]) / float64(period)
	}
	s /= float64(period)
	b /= float64(period)
	lastS = s
	if s != 0 {
		for i := 0; i < period; i++ {
			seasonal[i] = vs[i] / s
		}
	}
	for i := period; i < len(vs); i++ {
		if i < 0 {
			return nil, oob(i)
		}
		if mult {
			s = alpha*(vs[i]/seasonal[i-period]) + (1.0-alpha)*(lastS+lastB)
		} else {
			s = alpha*(vs[i]-seasonal[i-period]) + (1.0-alpha)*(lastS+lastB)
		}
		b = beta*(s-lastS) + (1-beta)*lastB
		if mult {
			seasonal[i] = gamma*(vs[i]/(lastS+lastB)) + (1-gamma)*seasonal[i-period]
		} else {
			seasonal[i] = gamma*(vs[i]-(lastS-lastB)) + (1-gamma)*seasonal[i-period]
		}
		lastS, lastB = s, b
	}
	out := make([]float64, n)
	for i := 1; i <= n; i++ {
		if period == 0 {
			return nil, &hwError{"arithmetic_exception", "/ by zero"}
		}
		idx := len(values) - period + (i-1)%period
		if idx < 0 || idx >= len(seasonal) {
			return nil, oob(idx)
		}
		if mult {
			out[i-1] = (s + float64(i)*b) * seasonal[idx]
		} else {
			out[i-1] = s + float64(i)*b + seasonal[idx]
		}
	}
	return out, nil
}

// parseMovAvg reads a moving_avg body as MovAvgPipelineAggregationBuilder
// does: window, predict, minimize, the model and its settings.
func parseMovAvg(p pipelineDef) (window, predict int, model movAvgModel, minimize bool, err error) {
	parseErr := func(format string, args ...any) *esError {
		return esErr(400, "parsing_exception", format, args...).with("line", 1).with("col", 1)
	}
	window = 5
	if v, ok := p.body["window"]; ok {
		f, _ := numVal(v)
		if window = int(f); window <= 0 {
			return 0, 0, model, false, parseErr("[window] value must be a positive, non-zero integer.  Value supplied was [null] in [%s].", p.name)
		}
	}
	if v, ok := p.body["predict"]; ok {
		f, _ := numVal(v)
		if predict = int(f); predict <= 0 {
			return 0, 0, model, false, parseErr("[predict] value must be a positive integer.  Value supplied was [%d] in [%s].", predict, p.name)
		}
	}
	model = movAvgModel{kind: "simple"}
	if v, ok := p.body["model"]; ok {
		model.kind = scalarString(v)
	}
	settings := map[string]any{}
	if sm, ok := p.body["settings"].(map[string]any); ok {
		for k, v := range sm {
			settings[k] = v
		}
	}
	settingsErr := func(format string, args ...any) error {
		return causedBy(parseErr("Could not parse settings for model [%s].", model.kind), esErr(400, "parse_exception", format, args...))
	}
	javaType := func(v any) string {
		switch v.(type) {
		case string:
			return "String"
		case bool:
			return "Boolean"
		case []any:
			return "ArrayList"
		case map[string]any:
			return "LinkedHashMap"
		}
		return "Object"
	}
	dbl := func(name string, def float64) (float64, error) {
		v, ok := settings[name]
		if !ok || v == nil {
			return def, nil
		}
		if !isNumber(v) {
			return 0, settingsErr("Parameter [%s] must be a double, type `%s` provided instead", name, javaType(v))
		}
		f, _ := numVal(v)
		if f < 0 || f > 1 {
			return 0, settingsErr("Parameter [%s] must be between 0-1 inclusive.  Providedvalue was [%s]", name, javaDouble(f))
		}
		delete(settings, name)
		return f, nil
	}
	switch model.kind {
	case "simple", "linear":
	case "ewma":
		if model.alpha, err = dbl("alpha", 0.3); err != nil {
			return
		}
	case "holt":
		if model.alpha, err = dbl("alpha", 0.3); err != nil {
			return
		}
		if model.beta, err = dbl("beta", 0.1); err != nil {
			return
		}
	case "holt_winters":
		if model.alpha, err = dbl("alpha", 0.3); err != nil {
			return
		}
		if model.beta, err = dbl("beta", 0.1); err != nil {
			return
		}
		if model.gamma, err = dbl("gamma", 0.3); err != nil {
			return
		}
		model.period = 1
		if v, ok := settings["period"]; ok && v != nil {
			if !isNumber(v) {
				return 0, 0, model, false, settingsErr("Parameter [period] must be an integer, type `%s` provided instead", javaType(v))
			}
			f, _ := numVal(v)
			model.period = int(f)
			delete(settings, "period")
		}
		if v, ok := settings["type"]; ok && v != nil {
			s, isStr := v.(string)
			if !isStr {
				return 0, 0, model, false, settingsErr("Parameter [type] must be a String, type `%s` provided instead", javaType(v))
			}
			switch s {
			case "add":
			case "mult":
				model.mult = true
			default:
				return 0, 0, model, false, esErr(400, "parse_exception", "failed to parse seasonality type [%s]. accepted values are [[add, mult]]", s)
			}
			delete(settings, "type")
		}
		model.pad = model.mult
		if v, ok := settings["pad"]; ok && v != nil {
			b, isBool := v.(bool)
			if !isBool {
				return 0, 0, model, false, settingsErr("Parameter [pad] must be a boolean, type `%s` provided instead", javaType(v))
			}
			model.pad = b
			delete(settings, "pad")
		}
	default:
		return 0, 0, model, false, parseErr("no [moving_avg_model] registered for [%s]", model.kind)
	}
	if len(settings) > 0 {
		keys := sortedKeys(settings)
		return 0, 0, model, false, settingsErr("Unrecognized parameter(s): [[%s]]", strings.Join(keys, ", "))
	}
	minimize = model.kind == "holt_winters"
	if v, ok := p.body["minimize"].(bool); ok {
		minimize = v
		if v && !model.canBeMinimized() {
			names := map[string]string{"simple": "SimpleModel", "linear": "LinearModel"}
			return 0, 0, model, false, esErr(400, "action_request_validation_exception",
				"Validation Failed: 1: The [org.opensearch.search.aggregations.pipeline.%s@0] model cannot be minimized for aggregation [%s];", names[model.kind], p.name)
		}
	}
	if model.kind == "holt_winters" && window < 2*model.period {
		return 0, 0, model, false, esErr(400, "illegal_argument_exception",
			"Field [window] must be at least twice as large as the period when using Holt-Winters.  Value provided was [%d], which is less than (2*period) == %d", window, 2*model.period)
	}
	return window, predict, model, minimize, nil
}

func isNumber(v any) bool {
	switch v.(type) {
	case float64, int, int64:
		return true
	}
	_, ok := v.(interface{ Float64() (float64, error) })
	return ok
}

// movingAvg runs a moving_avg pipeline over a histogram's buckets.
func (c *aggCtx) movingAvg(p pipelineDef, buckets []any) ([]any, error) {
	window, predict, model, minimize, err := parseMovAvg(p)
	if err != nil {
		return nil, err
	}
	gp := gapPolicyOf(p.body)
	path := p.paths["_value"]
	bm := func(b any) map[string]any { m, _ := b.(map[string]any); return m }
	hwFail := func(err error) error {
		if e, ok := err.(*hwError); ok {
			return shardFailure("fetch", esErr(400, e.class, "%s", e.msg))
		}
		return err
	}
	if minimize && model.canBeMinimized() {
		model = minimizeMovAvg(buckets, path, gp, window, model)
	}
	capacity := min(window, len(buckets))
	var values []float64
	lastValidPosition := 0
	var lastValid map[string]any
	for i, b := range buckets {
		v := bucketValue(bm(b), path, gp)
		if math.IsNaN(v) {
			continue
		}
		if model.hasValue(len(values)) {
			r, err := model.next(values)
			if err != nil {
				return nil, hwFail(err)
			}
			bm(b)[p.name] = simpleValue(r)
		}
		if predict > 0 {
			lastValid, lastValidPosition = bm(b), i
		}
		values = append(values, v)
		if len(values) > capacity {
			values = values[1:]
		}
	}
	if len(buckets) > 0 && predict > 0 {
		preds, err := model.predict(values, predict)
		if err != nil {
			return nil, hwFail(err)
		}
		key := map[string]any{"key": 0.0} // Java's lastValidKey starts at 0
		if lastValid != nil {
			key = lastValid
		}
		for i, v := range preds {
			if c.histNext == nil {
				break
			}
			next := c.histNext(key)
			if pos := lastValidPosition + i + 1; pos < len(buckets) {
				b := bm(buckets[pos])
				for k, kv := range next {
					b[k] = kv
				}
				b[p.name] = simpleValue(v)
			} else {
				nb := map[string]any{"doc_count": 0, p.name: simpleValue(v)}
				for k, kv := range next {
					nb[k] = kv
				}
				buckets = append(buckets, nb)
			}
			key = next
		}
	}
	return buckets, nil
}

// minimizeMovAvg is MovAvgPipelineAggregator.minimize: the model's
// coefficients fitted to the last window values (test) after the window
// before them (train) by SimulatedAnealingMinimizer, which is random.
func minimizeMovAvg(buckets []any, path string, gp gapPolicy, window int, model movAvgModel) movAvgModel {
	if window*2 > len(buckets) {
		return model
	}
	var vals []float64
	for i := len(buckets) - 1; i >= 0 && len(vals) < 2*window; i-- {
		m, _ := buckets[i].(map[string]any)
		if v := bucketValue(m, path, gp); !math.IsNaN(v) {
			vals = append(vals, v)
		}
	}
	if len(vals) < 2*window {
		return model
	}
	test := make([]float64, window)
	train := make([]float64, window)
	for i := 0; i < window; i++ {
		test[window-1-i] = vals[i]
		train[window-1-i] = vals[window+i]
	}
	cost := func(m movAvgModel) float64 {
		preds, err := m.predict(train, len(test))
		if err != nil {
			return math.Inf(1)
		}
		e := 0.0
		for i := range preds {
			e += math.Abs(test[i] - preds[i])
		}
		return e
	}
	temp, minTemp, alpha := 1.0, 0.0001, 0.9
	best, old := model, model
	oldCost := cost(model)
	bestCost := oldCost
	for temp > minTemp {
		for i := 0; i < 100; i++ {
			nm := old.neighbor()
			nc := cost(nm)
			ap := 1.0
			if nc >= oldCost {
				ap = math.Exp(-(nc - oldCost) / temp)
			}
			if ap > rand.Float64() {
				old, oldCost = nm, nc
				if nc < bestCost {
					best, bestCost = nm, nc
				}
			}
		}
		temp *= alpha
	}
	return best
}
