package brief

import (
	"github.com/glycerine/bleve/v2/document"
)

// esKeywordMax: a non-text value longer than this many bytes is indexed
// as esLongValue, a term every such value shares.
const esKeywordMax = 256

// esLongValue is the term of every long non-text value.
const esLongValue = "\x00long"

// esBleveDoc is the bleve document of an ES document under fields (the
// index's mapping): not yet built.
func esBleveDoc(id string, src map[string]any, fields map[string]*esField) *document.Document {
	return document.NewDocument(id)
}
