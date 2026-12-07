package brief

import (
	"math"
	"sort"
	"strconv"
	"strings"
)

// Geo aggregations for OSD's coordinate and tile maps: geohash_grid and
// geotile_grid buckets, the geo_centroid metric each bucket carries, and
// geo_bounds. Points are read from _source (lat/lon objects, "lat,lon"
// strings, [lon, lat] arrays, geohashes, WKT POINTs) and quantized the
// way Lucene's LatLonPoint stores them, so cells and centroids match.

type geoPoint struct{ lat, lon float64 }

const (
	geoLatDecode = 180.0 / (1 << 32)
	geoLonDecode = 360.0 / (1 << 32)
)

// quantize rounds a point to Lucene's 32-bit encoding (GeoEncodingUtils).
func (p geoPoint) quantize() geoPoint {
	lat := p.lat
	if lat == 90 {
		lat = math.Nextafter(90, 0)
	}
	lon := p.lon
	if lon == 180 {
		lon = math.Nextafter(180, 0)
	}
	return geoPoint{lat: float64(int32(math.Floor(lat/geoLatDecode))) * geoLatDecode,
		lon: float64(int32(math.Floor(lon/geoLonDecode))) * geoLonDecode}
}

// rawFieldValues returns the source values at a dotted path, without
// flattening a leaf array (a [lon, lat] pair).
func rawFieldValues(src map[string]any, path string) []any {
	var out []any
	var walk func(v any, rest string)
	walk = func(v any, rest string) {
		if rest == "" {
			if v != nil {
				out = append(out, v)
			}
			return
		}
		switch x := v.(type) {
		case map[string]any:
			if c, ok := x[rest]; ok {
				walk(c, "")
			}
			for i := 0; i < len(rest); i++ {
				if rest[i] == '.' {
					if c, ok := x[rest[:i]]; ok {
						walk(c, rest[i+1:])
					}
				}
			}
		case []any:
			for _, e := range x {
				walk(e, rest)
			}
		}
	}
	walk(src, path)
	return out
}

// parseGeoPoint reads one point value; ok is false for anything else.
func parseGeoPoint(v any) (geoPoint, bool) {
	switch x := v.(type) {
	case map[string]any:
		lat, ok1 := numVal(x["lat"])
		lon, ok2 := numVal(x["lon"])
		if ok1 && ok2 {
			return geoPoint{lat, lon}, true
		}
		if coords, ok := x["coordinates"].([]any); ok && len(coords) >= 2 {
			lon, ok1 := numVal(coords[0])
			lat, ok2 := numVal(coords[1])
			return geoPoint{lat, lon}, ok1 && ok2
		}
	case []any:
		if len(x) >= 2 {
			lon, ok1 := numVal(x[0])
			lat, ok2 := numVal(x[1])
			return geoPoint{lat, lon}, ok1 && ok2
		}
	case string:
		s := strings.TrimSpace(x)
		if up := strings.ToUpper(s); strings.HasPrefix(up, "POINT") {
			f := strings.Fields(strings.Trim(strings.TrimSpace(s[5:]), "()"))
			if len(f) >= 2 {
				lon, err1 := strconv.ParseFloat(f[0], 64)
				lat, err2 := strconv.ParseFloat(f[1], 64)
				return geoPoint{lat, lon}, err1 == nil && err2 == nil
			}
			return geoPoint{}, false
		}
		if i := strings.IndexByte(s, ','); i >= 0 {
			lat, err1 := strconv.ParseFloat(strings.TrimSpace(s[:i]), 64)
			lon, err2 := strconv.ParseFloat(strings.TrimSpace(s[i+1:]), 64)
			return geoPoint{lat, lon}, err1 == nil && err2 == nil
		}
		return geohashDecode(s)
	}
	return geoPoint{}, false
}

// geoPoints are a doc's quantized points in field.
func geoPoints(d aggDoc, field string) []geoPoint {
	var out []geoPoint
	add := func(v any) {
		if p, ok := parseGeoPoint(v); ok && p.lat >= -90 && p.lat <= 90 && p.lon >= -180 && p.lon <= 180 {
			out = append(out, p.quantize())
		}
	}
	for _, v := range rawFieldValues(d.d.src, field) {
		if l, ok := v.([]any); ok {
			if _, isNum := numVal(l[0]); len(l) > 0 && isNum && len(l) <= 3 {
				if _, isStr := l[0].(string); !isStr {
					add(l)
					continue
				}
			}
			for _, e := range l {
				add(e)
			}
			continue
		}
		add(v)
	}
	return out
}

const geohashBase32 = "0123456789bcdefghjkmnpqrstuvwxyz"

func geohashEncode(p geoPoint, precision int) string {
	latLo, latHi, lonLo, lonHi := -90.0, 90.0, -180.0, 180.0
	var b strings.Builder
	bit, ch, even := 0, 0, true
	for b.Len() < precision {
		if even {
			mid := (lonLo + lonHi) / 2
			if p.lon >= mid {
				ch = ch<<1 | 1
				lonLo = mid
			} else {
				ch <<= 1
				lonHi = mid
			}
		} else {
			mid := (latLo + latHi) / 2
			if p.lat >= mid {
				ch = ch<<1 | 1
				latLo = mid
			} else {
				ch <<= 1
				latHi = mid
			}
		}
		even = !even
		if bit++; bit == 5 {
			b.WriteByte(geohashBase32[ch])
			bit, ch = 0, 0
		}
	}
	return b.String()
}

func geohashDecode(s string) (geoPoint, bool) {
	if s == "" || len(s) > 12 {
		return geoPoint{}, false
	}
	latLo, latHi, lonLo, lonHi := -90.0, 90.0, -180.0, 180.0
	even := true
	for _, c := range strings.ToLower(s) {
		ix := strings.IndexRune(geohashBase32, c)
		if ix < 0 {
			return geoPoint{}, false
		}
		for k := 4; k >= 0; k-- {
			on := ix>>k&1 == 1
			if even {
				mid := (lonLo + lonHi) / 2
				if on {
					lonLo = mid
				} else {
					lonHi = mid
				}
			} else {
				mid := (latLo + latHi) / 2
				if on {
					latLo = mid
				} else {
					latHi = mid
				}
			}
			even = !even
		}
	}
	return geoPoint{(latLo + latHi) / 2, (lonLo + lonHi) / 2}, true
}

// geotileXY is GeoTileUtils.longEncode's tile of p at zoom z.
func geotileXY(p geoPoint, z int) (int64, int64) {
	tiles := int64(1) << z
	lat := math.Max(-85.05112878, math.Min(85.05112878, p.lat))
	x := int64(math.Floor((p.lon + 180) / 360 * float64(tiles)))
	s := math.Sin(lat * math.Pi / 180)
	y := int64(math.Floor((0.5 - math.Log((1+s)/(1-s))/(4*math.Pi)) * float64(tiles)))
	x = max(0, min(x, tiles-1))
	y = max(0, min(y, tiles-1))
	return x, y
}

func (c *aggCtx) geoGrid(typ string, body, sub map[string]any, docs []aggDoc) (map[string]any, error) {
	field, _ := body["field"].(string)
	precision := 5
	maxP := 12
	if typ == "geotile_grid" {
		precision, maxP = 7, 29
	}
	if v, ok := body["precision"]; ok {
		f, ok := numVal(v)
		if !ok {
			return nil, esErr(400, "illegal_argument_exception", "Brief does not support distance precisions [%v]", v)
		}
		precision = int(f)
	}
	if precision < 0 || precision > maxP || typ == "geohash_grid" && precision < 1 {
		return nil, esErr(400, "illegal_argument_exception", "Invalid geo%s_grid precision of %d. Must be between %d and %d.",
			strings.TrimSuffix(strings.TrimPrefix(typ, "geo"), "_grid"), precision, map[bool]int{true: 1, false: 0}[typ == "geohash_grid"], maxP)
	}
	size := 10000
	if v, ok := numVal(body["size"]); ok {
		size = int(v)
	}
	type cell struct {
		key  string
		x, y int64 // geotile; geohash sorts by key
		docs []aggDoc
	}
	cells := map[string]*cell{}
	for _, d := range docs {
		seen := map[string]bool{}
		for _, p := range geoPoints(d, field) {
			var k string
			var x, y int64
			if typ == "geohash_grid" {
				k = geohashEncode(p, precision)
			} else {
				x, y = geotileXY(p, precision)
				k = strconv.Itoa(precision) + "/" + strconv.FormatInt(x, 10) + "/" + strconv.FormatInt(y, 10)
			}
			if seen[k] {
				continue
			}
			seen[k] = true
			if cells[k] == nil {
				cells[k] = &cell{key: k, x: x, y: y}
			}
			cells[k].docs = append(cells[k].docs, d)
		}
	}
	var cs []*cell
	for _, c := range cells {
		cs = append(cs, c)
	}
	// doc_count desc, then the cell's long encoding desc (BucketPriorityQueue)
	sort.Slice(cs, func(i, j int) bool {
		a, b := cs[i], cs[j]
		if len(a.docs) != len(b.docs) {
			return len(a.docs) > len(b.docs)
		}
		if typ == "geotile_grid" {
			if a.x != b.x {
				return a.x > b.x
			}
			return a.y > b.y
		}
		return a.key > b.key
	})
	if len(cs) > size {
		cs = cs[:size]
	}
	buckets := []any{}
	for _, cl := range cs {
		b, err := c.withSub(map[string]any{"key": cl.key, "doc_count": len(cl.docs)}, sub, cl.docs)
		if err != nil {
			return nil, err
		}
		buckets = append(buckets, b)
	}
	if err := checkParentPipelines(sub, typ, 0); err != nil {
		return nil, err
	}
	buckets, err := c.parentPipelines(sub, buckets)
	if err != nil {
		return nil, err
	}
	return map[string]any{"buckets": buckets}, nil
}

func (c *aggCtx) geoMetric(typ string, body map[string]any, docs []aggDoc) (map[string]any, error) {
	field, _ := body["field"].(string)
	var pts []geoPoint
	for _, d := range docs {
		pts = append(pts, geoPoints(d, field)...)
	}
	if typ == "geo_centroid" {
		out := map[string]any{"count": len(pts)}
		if len(pts) > 0 {
			// Kahan sums, as GeoCentroidAggregator's CompensatedSum
			var lat, lon, cLat, cLon float64
			kahan := func(sum, comp *float64, x float64) {
				y := x - *comp
				t := *sum + y
				*comp = (t - *sum) - y
				*sum = t
			}
			for _, p := range pts {
				kahan(&lat, &cLat, p.lat)
				kahan(&lon, &cLon, p.lon)
			}
			n := float64(len(pts))
			out["location"] = map[string]any{"lat": lat / n, "lon": lon / n}
		}
		return out, nil
	}
	if len(pts) == 0 {
		return map[string]any{}, nil
	}
	top, bottom := math.Inf(-1), math.Inf(1)
	posLeft, posRight, negLeft, negRight := math.Inf(1), math.Inf(-1), math.Inf(1), math.Inf(-1)
	for _, p := range pts {
		top, bottom = math.Max(top, p.lat), math.Min(bottom, p.lat)
		if p.lon >= 0 {
			posLeft, posRight = math.Min(posLeft, p.lon), math.Max(posRight, p.lon)
		} else {
			negLeft, negRight = math.Min(negLeft, p.lon), math.Max(negRight, p.lon)
		}
	}
	var left, right float64
	switch {
	case math.IsInf(posLeft, 0):
		left, right = negLeft, negRight
	case math.IsInf(negLeft, 0):
		left, right = posLeft, posRight
	case body["wrap_longitude"] != false && (180-posLeft)-(-180-negRight) < posRight-negLeft:
		left, right = posLeft, negRight
	default:
		left, right = negLeft, posRight
	}
	return map[string]any{"bounds": map[string]any{
		"top_left":     map[string]any{"lat": top, "lon": left},
		"bottom_right": map[string]any{"lat": bottom, "lon": right}}}, nil
}

// geoBoundingBox compiles a geo_bounding_box query body.
func geoBoundingBox(body map[string]any) (func(aggDoc) bool, error) {
	var field string
	var box map[string]any
	for k, v := range body {
		switch k {
		case "ignore_unmapped", "validation_method", "type", "_name", "boost":
			continue
		}
		field = k
		box, _ = v.(map[string]any)
	}
	if box == nil {
		return nil, esErr(400, "parsing_exception", "failed to parse [geo_bounding_box] query. field name expected")
	}
	pt := func(k string) (geoPoint, bool) {
		if v, ok := box[k]; ok {
			return parseGeoPoint(v)
		}
		return geoPoint{}, false
	}
	var top, left, bottom, right float64
	if tl, ok := pt("top_left"); ok {
		br, ok := pt("bottom_right")
		if !ok {
			return nil, esErr(400, "parsing_exception", "failed to parse bounding box. bottom_right missing")
		}
		top, left, bottom, right = tl.lat, tl.lon, br.lat, br.lon
	} else if tr, ok := pt("top_right"); ok {
		bl, ok := pt("bottom_left")
		if !ok {
			return nil, esErr(400, "parsing_exception", "failed to parse bounding box. bottom_left missing")
		}
		top, right, bottom, left = tr.lat, tr.lon, bl.lat, bl.lon
	} else {
		var ok [4]bool
		top, ok[0] = numVal(box["top"])
		left, ok[1] = numVal(box["left"])
		bottom, ok[2] = numVal(box["bottom"])
		right, ok[3] = numVal(box["right"])
		if !ok[0] || !ok[1] || !ok[2] || !ok[3] {
			return nil, esErr(400, "parsing_exception", "failed to parse bounding box. Conflicting definition found using well-known text and explicit corners.")
		}
	}
	return func(d aggDoc) bool {
		for _, p := range geoPoints(d, field) {
			if p.lat > top || p.lat < bottom {
				continue
			}
			if left <= right && p.lon >= left && p.lon <= right || left > right && (p.lon >= left || p.lon <= right) {
				return true
			}
		}
		return false
	}, nil
}
