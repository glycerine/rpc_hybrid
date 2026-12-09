package brief

import (
	"testing"
	"time"
)

// OpenSearch's strict_date_optional_time takes a date and a 'T' with
// the time after it left out: OSD's flights sample data sends
// "2026-12-02T" (its timestamp translation keeps the source's time part,
// which there is empty), and a 'T' with only a zone.
func TestOS_DateOptionalTimeBareT(t *testing.T) {
	for in, want := range map[string]time.Time{
		"2018-01-02T":       time.Date(2018, 1, 2, 0, 0, 0, 0, time.UTC),
		"2018-01-02TZ":      time.Date(2018, 1, 2, 0, 0, 0, 0, time.UTC),
		"2018-01-02T+01:00": time.Date(2018, 1, 1, 23, 0, 0, 0, time.UTC),
	} {
		ms, ok := toEpochMillis(in, "")
		if !ok || ms != want.UnixMilli() {
			t.Errorf("%q: %v %v, want %v", in, ok, time.UnixMilli(ms).UTC(), want)
		}
	}
}
