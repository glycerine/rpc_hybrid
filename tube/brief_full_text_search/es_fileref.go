package brief

import (
	"bytes"
	"encoding/hex"
	"encoding/json"
)

// readFileItem is a _bulk?brief_files=true document line: the file it
// names, read from this node's disk and kept by path. The line is
// {"path": absolute path, "rel": its name as shown, "blake3": hex hash
// of its content}. The hash proves the client knows the content: a
// client cannot have a file it could not read indexed, and so returned
// as _source. A wrong hash says nothing of the file.
func readFileItem(line []byte) ([]byte, *FileRef, *esError) {
	var spec struct {
		Path   string `json:"path"`
		Rel    string `json:"rel"`
		Blake3 string `json:"blake3"`
	}
	if err := json.Unmarshal(line, &spec); err != nil || spec.Path == "" || spec.Blake3 == "" {
		return nil, nil, esErr(400, "document_parsing_exception", "brief_files: a document line is {\"path\": ..., \"rel\": ..., \"blake3\": ...}")
	}
	want, err := hex.DecodeString(spec.Blake3)
	if err != nil {
		return nil, nil, esErr(400, "document_parsing_exception", "brief_files: blake3 is not hex")
	}
	body, ref, err := readFileVersion(spec.Path)
	if err != nil {
		return nil, nil, esErr(400, "brief_file_exception", "%v", err)
	}
	if !bytes.Equal(ref.Blake3, want) {
		return nil, nil, esErr(400, "brief_file_exception", "brief: %s: its content does not have the blake3 hash sent", spec.Path)
	}
	ref.Rel = spec.Rel
	return fileSource(spec.Path, spec.Rel, body), ref, nil
}

// fileReadErr is the error a read of d returns when d is kept by path
// and its file is missing or changed: rather than a source without its
// body, or another version's.
func fileReadErr(d *DocRec) error {
	if d.FileError == "" {
		return nil
	}
	return esErr(500, "brief_source_file_exception", "%s", d.FileError)
}
