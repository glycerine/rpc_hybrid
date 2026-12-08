package brief

import (
	"time"

	"github.com/blevesearch/bleve/v2/analysis"
	"github.com/blevesearch/bleve/v2/analysis/datetime/optional"
	"github.com/blevesearch/bleve/v2/registry"
)

// boundedDateParserName names bleve's default date detection
// (dateTimeOptional) with a length bound: see boundedDateParser.
const boundedDateParserName = "briefDateTimeOptional"

// maxDateLen bounds the strings date detection tries. The longest of
// dateTimeOptional's layouts (RFC 3339 with nanoseconds and an offset) is
// 35 bytes; the bound leaves room for longer fractional seconds.
const maxDateLen = 64

// boundedDateParser is bleve's dateTimeOptional parser, except that a
// string over maxDateLen is refused at once. bleve's dynamic mapping
// tries date detection on every unmapped string field, and the
// underlying time.Parse copies the whole input into each failure's error
// (twice, for each of six layouts): for a 100 MB field, 1.2 GB of
// garbage. No string that long is a date.
type boundedDateParser struct{ p analysis.DateTimeParser }

func (b boundedDateParser) ParseDateTime(s string) (time.Time, string, error) {
	if len(s) > maxDateLen {
		return time.Time{}, "", analysis.ErrInvalidDateTime
	}
	return b.p.ParseDateTime(s)
}

func init() {
	err := registry.RegisterDateTimeParser(boundedDateParserName, func(config map[string]any, cache *registry.Cache) (analysis.DateTimeParser, error) {
		p, err := cache.DateTimeParserNamed(optional.Name)
		if err != nil {
			return nil, err
		}
		return boundedDateParser{p}, nil
	})
	if err != nil {
		panic(err)
	}
}
