package brief

import (
	"encoding/json"

	"github.com/glycerine/bleve/v2"
	"github.com/glycerine/bleve/v2/mapping"
)

// The composite _all field indexes every field's terms a second time,
// for searches that name no field: about a quarter of what indexing
// allocates. Elasticsearch dropped it in 6.0. Brief keeps it as an index
// option, off unless asked for (IndexSpec.AllField: index.brief.all_field), recorded in the
// index's mapping as a disabled _all sub-document, which bleve honors.
// Without it, an ES search that names no field looks in each of the
// index's own fields instead.

// withAllField records in the mapping raw whether documents get an _all
// field: on, bleve's default; off, a disabled _all in the default and
// every type mapping that does not say already.
func withAllField(raw []byte, on bool) ([]byte, error) {
	if on {
		return raw, nil
	}
	im := bleve.NewIndexMapping()
	if len(raw) > 0 {
		if err := json.Unmarshal(raw, im); err != nil {
			return nil, err
		}
	}
	dms := []*mapping.DocumentMapping{im.DefaultMapping}
	for _, dm := range im.TypeMapping {
		dms = append(dms, dm)
	}
	changed := false
	for _, dm := range dms {
		if dm == nil || dm.Properties["_all"] != nil {
			continue
		}
		dm.AddSubDocumentMapping("_all", &mapping.DocumentMapping{Enabled: false})
		changed = true
	}
	if !changed {
		return raw, nil
	}
	return json.Marshal(im)
}

// allFieldOff reports whether the mapping keeps documents out of _all.
func allFieldOff(im *mapping.IndexMappingImpl) bool {
	if im == nil || im.DefaultMapping == nil {
		return false
	}
	all := im.DefaultMapping.Properties["_all"]
	return all != nil && !all.Enabled
}
