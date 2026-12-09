package brief

import (
	"bytes"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"io"
	"log"
	"os"
	"path/filepath"
	"sync"

	"github.com/glycerine/blake3"
)

// Documents kept by path. brief index writes each file as a FileRef: the
// store keeps the file's path, size, mtime and hash under f/<seq> (its
// version record, in place of v/<seq>), and reads the file whenever the
// document's source is wanted. The operator guarantees the files stay
// where they are, unchanged, as long as the index does; a read that
// finds a file gone or changed returns the document without its body,
// with an error naming the file (DocRec.FileErr). brief copyin keeps
// copying bodies into v/.

// refKey holds the FileRef of the document version written by op seq,
// when that version is kept by path; verKey holds it otherwise.
func refKey(seq uint64) string { return fmt.Sprintf("f/%016x", seq) }

// fileDocID is the ID of the document for the file at absolute path p:
// a hash of p, so indexing a file again replaces its document.
func fileDocID(p string) string {
	sum := blake3.Sum256([]byte(p))
	return hex.EncodeToString(sum[:10])
}

// fileSource is the source of the document for the file at absolute path
// p, shown as rel, with the file's content body; without it (body nil),
// the same document's title, url and path alone.
func fileSource(p, rel string, body []byte) []byte {
	m := map[string]string{"title": filepath.Base(p), "url": "file://" + p, "path": rel}
	if body != nil {
		m["body"] = string(body)
	}
	src, _ := json.Marshal(m)
	return src
}

// FilesMappings are the ES mappings of an index of files (brief index,
// brief copyin): the document fileSource makes, its text english
// (stemmed, without stop words), its url a keyword, and its path both.
const FilesMappings = `{"properties":{` +
	`"title":{"type":"text","analyzer":"english","fields":{"keyword":{"type":"keyword","ignore_above":256}}},` +
	`"url":{"type":"keyword"},` +
	`"path":{"type":"text","fields":{"keyword":{"type":"keyword","ignore_above":1024}}},` +
	`"body":{"type":"text","analyzer":"english"}}}`

// FilesIndexBody is the ES create-index body of an index of files with
// shards shards (0: the default).
func FilesIndexBody(shards int) []byte {
	settings := map[string]any{}
	if shards > 0 {
		settings["index.number_of_shards"] = shards
	}
	b, _ := json.Marshal(map[string]any{"settings": settings, "mappings": json.RawMessage(FilesMappings)})
	return b
}

// FileRefDoc is the write of the file at absolute path p, shown as rel,
// kept by path: Source is its document, read now, and Ref the file's
// identity. A file that is not regular, is over MaxFileDocBytes or holds
// a NUL byte (is binary) is refused, as by brief copyin.
func FileRefDoc(p, rel string) (WriteReq, error) {
	body, ref, err := readFileVersion(p)
	if err != nil {
		return WriteReq{}, err
	}
	ref.Rel = rel
	return WriteReq{Op: OpIndex, ID: fileDocID(p), Source: fileSource(p, rel, body), Ref: ref}, nil
}

// readFileVersion reads the file at p, checked as a document, and its
// identity: the size and mtime of the open file, and the hash of what was
// read.
func readFileVersion(p string) ([]byte, *FileRef, error) {
	if !filepath.IsAbs(p) {
		return nil, nil, fmt.Errorf("brief: %s: a file kept by path is named by its absolute path", p)
	}
	f, err := os.Open(p)
	if err != nil {
		return nil, nil, err
	}
	defer f.Close()
	info, err := f.Stat()
	if err != nil {
		return nil, nil, err
	}
	switch {
	case !info.Mode().IsRegular():
		return nil, nil, fmt.Errorf("brief: %s is not a regular file", p)
	case info.Size() > MaxFileDocBytes:
		return nil, nil, fmt.Errorf("brief: %s is over %d bytes", p, MaxFileDocBytes)
	}
	body := make([]byte, info.Size())
	if _, err := io.ReadFull(f, body); err != nil {
		return nil, nil, fmt.Errorf("brief: reading %s: %v", p, err)
	}
	if bytes.IndexByte(body, 0) >= 0 {
		return nil, nil, fmt.Errorf("brief: %s is binary (holds a NUL byte)", p)
	}
	sum := blake3.Sum256(body)
	return body, &FileRef{Path: p, Size: info.Size(), MtimeNs: info.ModTime().UnixNano(), Blake3: sum[:]}, nil
}

// fileRefError says a document kept by path could not be read whole.
type fileRefError struct {
	path, why string
}

func (e *fileRefError) Error() string {
	return fmt.Sprintf("brief: %s, kept by path, %s; run brief index on it again, or brief deindex", e.path, e.why)
}

// readRef is the source of the version ref names: read from its file,
// or, when the file is missing or no longer that version (size or mtime
// differ), the document without its body and why.
func readRef(ref *FileRef) ([]byte, error) {
	body, err := readRefBody(ref)
	if err != nil {
		return fileSource(ref.Path, ref.Rel, nil), err
	}
	return fileSource(ref.Path, ref.Rel, body), nil
}

// readRefBody is the content of the version ref names, read from its
// file, or why it cannot be: the file is missing or no longer that
// version (size or mtime differ).
func readRefBody(ref *FileRef) ([]byte, error) {
	head := func(why string) ([]byte, error) {
		return nil, &fileRefError{ref.Path, why}
	}
	f, err := os.Open(ref.Path)
	if os.IsNotExist(err) {
		return head("is missing")
	}
	if err != nil {
		return head(fmt.Sprintf("cannot be read: %v", err))
	}
	defer f.Close()
	info, err := f.Stat()
	if err != nil {
		return head(fmt.Sprintf("cannot be read: %v", err))
	}
	if info.Size() != ref.Size || info.ModTime().UnixNano() != ref.MtimeNs {
		return head("has changed since it was indexed (size or mtime differ)")
	}
	body := make([]byte, ref.Size)
	if _, err := io.ReadFull(f, body); err != nil {
		return head(fmt.Sprintf("cannot be read: %v", err))
	}
	return body, nil
}

// sameVersion reports whether a and b name the same version of a file.
func sameVersion(a, b *FileRef) bool {
	return a != nil && b != nil && a.Path == b.Path && a.Rel == b.Rel && a.Size == b.Size &&
		a.MtimeNs == b.MtimeNs && bytes.Equal(a.Blake3, b.Blake3)
}

// pendingBodies keeps the sources of versions kept by path from when a
// replica writes them until its indexer has them: it indexes the body the
// primary sent, as the file may not be on its disk yet (jsync). Bounded:
// past pendingBodyBytes, a version is left for the indexer to read from
// its file.
type pendingBodies struct {
	mu    sync.Mutex
	m     map[uint64]pendingBody
	bytes int
}

type pendingBody struct {
	ref *FileRef
	src []byte
}

const pendingBodyBytes = 64 << 20

func (p *pendingBodies) add(seq uint64, ref *FileRef, src []byte) {
	p.mu.Lock()
	defer p.mu.Unlock()
	if p.bytes+len(src) > pendingBodyBytes {
		return
	}
	if p.m == nil {
		p.m = map[uint64]pendingBody{}
	}
	if old, ok := p.m[seq]; ok {
		p.bytes -= len(old.src)
	}
	p.m[seq] = pendingBody{ref, src}
	p.bytes += len(src)
}

// get is the pending source of version seq, if it is ref's.
func (p *pendingBodies) get(seq uint64, ref *FileRef) ([]byte, bool) {
	p.mu.Lock()
	defer p.mu.Unlock()
	b, ok := p.m[seq]
	if !ok || !sameVersion(b.ref, ref) {
		return nil, false
	}
	return b.src, true
}

// dropThrough forgets the versions up to seq: indexed.
func (p *pendingBodies) dropThrough(seq uint64) {
	p.mu.Lock()
	defer p.mu.Unlock()
	for k, b := range p.m {
		if k <= seq {
			p.bytes -= len(b.src)
			delete(p.m, k)
		}
	}
}

// withPending is a getter whose version reads see p's pending sources.
// forIndex: the reader is the indexer, which takes a file's content as
// it is (DocRec.fileBody) rather than its JSON source.
type withPending struct {
	getter
	p        *pendingBodies
	forIndex bool
}

// loadRef fills d's Source from the FileRef in its version record b.
func loadRef(g getter, d *DocRec, b []byte) error {
	ref := &FileRef{}
	if _, err := ref.UnmarshalMsg(b); err != nil {
		return err
	}
	d.Ref = ref
	if wp, ok := g.(withPending); ok {
		if src, ok := wp.p.get(d.Seq, ref); ok {
			d.Source = src
			return nil
		}
		if wp.forIndex {
			body, err := readRefBody(ref)
			if err == nil {
				d.fileBody = body
				return nil
			}
			d.Source, d.FileError = fileSource(ref.Path, ref.Rel, nil), err.Error()
			return nil
		}
	}
	var err error
	if d.Source, err = readRef(ref); err != nil {
		d.FileError = err.Error()
	}
	return nil
}

// warnFileErr says, once per file and reason, that a document kept by
// path was indexed without its body.
func warnFileErr(id, err string) {
	if _, dup := warnedFileErrs.LoadOrStore(err, true); !dup {
		log.Printf("brief: warning: doc %s indexed without its body: %s", id, err)
	}
}

var warnedFileErrs sync.Map

// FileRefSpec is the write brief index sends for the file at absolute
// path p, shown as rel: its ID and FileRef (path, size, mtime, and the
// blake3 hash of its content), no Source; the node reads the file. The
// file is read here, in pieces, to hash it and check it as fileDoc does:
// not regular, over MaxFileDocBytes or binary makes no document.
func FileRefSpec(p, rel string) (WriteReq, bool) {
	f, err := os.Open(p)
	if err != nil {
		return WriteReq{}, false
	}
	defer f.Close()
	info, err := f.Stat()
	if err != nil || !info.Mode().IsRegular() || info.Size() > MaxFileDocBytes {
		return WriteReq{}, false
	}
	h := blake3.New(32, nil)
	bp := hashBufs.Get().(*[]byte)
	defer hashBufs.Put(bp)
	buf := *bp
	var n int64
	for {
		k, err := f.Read(buf)
		if bytes.IndexByte(buf[:k], 0) >= 0 {
			return WriteReq{}, false
		}
		h.Write(buf[:k])
		n += int64(k)
		if err == io.EOF {
			break
		}
		if err != nil {
			return WriteReq{}, false
		}
	}
	ref := &FileRef{Path: p, Rel: rel, Size: n, MtimeNs: info.ModTime().UnixNano(), Blake3: h.Sum(nil)}
	return WriteReq{Op: OpIndex, ID: fileDocID(p), Ref: ref}, true
}

// hashBufs: FileRefSpec's read buffers, one per file at a time rather
// than one per file.
var hashBufs = sync.Pool{New: func() any { b := make([]byte, 256<<10); return &b }}

// FileRefLine is the _bulk?brief_files=true document line for ref.
func FileRefLine(ref *FileRef) []byte {
	b, _ := json.Marshal(map[string]string{"path": ref.Path, "rel": ref.Rel, "blake3": hex.EncodeToString(ref.Blake3)})
	return b
}
