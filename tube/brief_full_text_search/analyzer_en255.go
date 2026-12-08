package brief

import (
	"github.com/glycerine/bleve/v2/analysis"
	"github.com/glycerine/bleve/v2/analysis/lang/en"
	truncatefilter "github.com/glycerine/bleve/v2/analysis/token/truncate"
	"github.com/glycerine/bleve/v2/registry"
)

// en255AnalyzerName is the analyzer new indexes get (DefaultNativeMapping):
// bleve's English analyzer ("en") with each token cut to its first
// maxTokenLength (255) characters before the rest, the standard
// tokenizer's limit, so a base64 blob or a run of one letter is not a
// term of its whole length. Queries are analyzed the same way, so the
// token still matches. Cut, not split as the ES engine's analyze splits
// it: bleve's chunked analysis carries each chunk's positions on, which
// a filter making more tokens would break.
const en255AnalyzerName = "en_255"

func init() {
	registry.RegisterAnalyzer(en255AnalyzerName, func(config map[string]interface{}, cache *registry.Cache) (analysis.Analyzer, error) {
		a, err := en.AnalyzerConstructor(config, cache)
		if err != nil {
			return nil, err
		}
		da, ok := a.(*analysis.DefaultAnalyzer)
		if !ok {
			return a, nil
		}
		rv := *da
		rv.TokenFilters = append([]analysis.TokenFilter{truncatefilter.NewTruncateTokenFilter(maxTokenLength)}, da.TokenFilters...)
		return &rv, nil
	})
}
