package brief

import "sync/atomic"

// applyDynamicRaw is not written yet.
func applyDynamicRaw(mappings map[string]any, raw []byte) (map[string]any, bool, error) {
	return mappings, false, nil
}

// dynRawFallbacks counts documents applyDynamicRaw decoded into a map.
var dynRawFallbacks atomic.Int64
