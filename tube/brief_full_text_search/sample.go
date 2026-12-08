package brief

import (
	"bytes"
	_ "embed"
	"encoding/json"
	"errors"
	"fmt"
	"io/fs"
	"os"
	"path/filepath"
	"regexp"
	"strings"
)

//go:embed ARCHITECTURE.md
var sampleArchitecture string

//go:embed DETAILED_DESIGN.md
var sampleDetailedDesign string

var nonSlug = regexp.MustCompile(`[^a-z0-9]+`)

func slug(s string) string {
	return strings.Trim(nonSlug.ReplaceAllString(strings.ToLower(s), "-"), "-")
}

// SampleDocs is the built-in demo corpus: Brief's own design documents,
// one document per section, so "brief webdemo -memonly" has something to
// search out of the box.
func SampleDocs() []WriteReq {
	var out []WriteReq
	for _, f := range []struct{ name, text string }{{"ARCHITECTURE.md", sampleArchitecture}, {"DETAILED_DESIGN.md", sampleDetailedDesign}} {
		var title string
		var body strings.Builder
		n := 0
		flush := func() {
			text := strings.TrimSpace(body.String())
			if title != "" && text != "" {
				src, _ := json.Marshal(map[string]string{"title": title, "body": text,
					"url": "brief://docs/" + f.name + "#" + slug(title), "file": f.name})
				out = append(out, WriteReq{Op: OpIndex, ID: fmt.Sprintf("%s-%03d-%s", slug(strings.TrimSuffix(f.name, ".md")), n, slug(title)), Source: src})
				n++
			}
			body.Reset()
		}
		for _, line := range strings.Split(f.text, "\n") {
			if strings.HasPrefix(line, "## ") || strings.HasPrefix(line, "### ") {
				flush()
				title = strings.TrimSpace(strings.TrimLeft(line, "#"))
				continue
			}
			if strings.HasPrefix(line, "# ") && title == "" {
				title = strings.TrimSpace(line[2:])
				continue
			}
			body.WriteString(line)
			body.WriteByte('\n')
		}
		flush()
	}
	return out
}

// DefaultTextExts are the file types DocsFromDir indexes by default.
var DefaultTextExts = []string{".md", ".txt", ".go", ".html", ".rst", ".org", ".tex", ".py", ".rs", ".c", ".h", ".java", ".js", ".ts"}

// MaxFileDocBytes bounds a file indexed as a document: 100 MB, as
// Elasticsearch's request limit (http.max_content_length) allows.
const MaxFileDocBytes = 100 << 20

// DocsFromDir makes one document per text file under dir: title is the
// file name, url its file:// URL, body its content. Hidden files and
// directories, binary files and files over MaxFileDocBytes are skipped.
func DocsFromDir(dir string, exts []string) ([]WriteReq, error) {
	return DocsFromDirExcluding(dir, exts, nil)
}

// DocsFromDirExcluding is DocsFromDir keeping out of the exclude
// directories (brief's own document storage): they are not walked, and a
// dir at or under one of them is an error (ErrInStorage).
func DocsFromDirExcluding(dir string, exts, exclude []string) ([]WriteReq, error) {
	var out []WriteReq
	err := walkDirDocs(dir, exts, exclude, fileDoc, func(d WriteReq, _ string) error {
		out = append(out, d)
		return nil
	}, nil)
	if err != nil {
		return nil, err
	}
	return out, nil
}

// ErrInStorage is returned for a path inside brief's own document
// storage, which ingest never reads.
var ErrInStorage = errors.New("inside brief's own document storage")

// realPath is p made absolute with its symlinks resolved, or just
// absolute and clean when it cannot be resolved (e.g. it does not exist).
func realPath(p string) string {
	abs, err := filepath.Abs(p)
	if err != nil {
		return filepath.Clean(p)
	}
	if r, err := filepath.EvalSymlinks(abs); err == nil {
		return r
	}
	return abs
}

// isUnder reports whether p is dir or lies under it (both clean).
func isUnder(p, dir string) bool {
	rel, err := filepath.Rel(dir, p)
	return err == nil && rel != ".." && !strings.HasPrefix(rel, ".."+string(filepath.Separator)) && !filepath.IsAbs(rel)
}

// CheckOutside returns an error wrapping ErrInStorage if path is one of
// the exclude directories or lies under one, comparing real paths (a
// symlink to storage is storage). Only paths are compared, never what
// the directories hold.
func CheckOutside(path string, exclude []string) error {
	rp := realPath(path)
	for _, ex := range exclude {
		if ex != "" && isUnder(rp, realPath(ex)) {
			return fmt.Errorf("%w: %s is in %s", ErrInStorage, path, ex)
		}
	}
	return nil
}

// UnderscoreReason says why an UnderscoreNamed path is not indexed.
const UnderscoreReason = "not indexed: a name in its path begins with _"

// UnderscoreNamed reports whether any name in path (made absolute)
// begins with _. Such a file or directory, and anything under such a
// directory, is never indexed, even named explicitly: like the Go tools,
// brief takes _ to mean "leave this out".
func UnderscoreNamed(path string) bool {
	abs, err := filepath.Abs(path)
	if err != nil {
		abs = path
	}
	for _, name := range strings.Split(filepath.ToSlash(abs), "/") {
		if strings.HasPrefix(name, "_") {
			return true
		}
	}
	return false
}

// skipName reports whether a walk passes over a file or directory of
// this name: hidden ones (.) and, as the Go tools do, those beginning
// with _.
func skipName(name string) bool {
	return strings.HasPrefix(name, ".") || strings.HasPrefix(name, "_")
}

// walkDirDocs calls fn, in walk order, with the document DocsFromDir
// makes for each text file under dir and the file's absolute path. It
// does not enter the exclude directories, telling skipped (if set) about
// each it passes over; dir itself inside one is an error. A dir with a
// _ name in its path is passed over too (UnderscoreNamed). An error from
// fn stops the walk and is returned.
func walkDirDocs(dir string, exts, exclude []string, mk docMaker, fn func(doc WriteReq, path string) error, skipped func(path, why string)) error {
	if len(exts) == 0 {
		exts = DefaultTextExts
	}
	want := map[string]bool{}
	for _, e := range exts {
		if !strings.HasPrefix(e, ".") {
			e = "." + e
		}
		want[strings.ToLower(e)] = true
	}
	abs, err := filepath.Abs(dir)
	if err != nil {
		return err
	}
	if err := CheckOutside(abs, exclude); err != nil {
		return err
	}
	if UnderscoreNamed(abs) {
		// as within a walk: never indexed, even named
		if skipped != nil {
			skipped(abs, UnderscoreReason)
		}
		return nil
	}
	var ex []string
	for _, e := range exclude {
		if e != "" {
			ex = append(ex, realPath(e))
		}
	}
	// Walk the real directory: WalkDir does not follow a symlink at its
	// root (it would see just the link), and real paths are what the
	// exclusions are compared with. Files are named under abs as given,
	// so their urls, and a later deindex of the same path, agree.
	root := realPath(abs)
	return filepath.WalkDir(root, func(p string, d fs.DirEntry, err error) error {
		if err != nil {
			return err
		}
		shown := abs + p[len(root):]
		if p != root && skipName(d.Name()) {
			if d.IsDir() {
				return filepath.SkipDir
			}
			return nil
		}
		if d.IsDir() {
			for _, e := range ex {
				if p == e {
					if skipped != nil {
						skipped(shown, "brief's own document storage")
					}
					return filepath.SkipDir
				}
			}
			return nil
		}
		if !want[strings.ToLower(filepath.Ext(p))] {
			return nil
		}
		if !d.Type().IsRegular() { // as before: symlinks under a directory are not followed
			return nil
		}
		rel, _ := filepath.Rel(abs, shown)
		if doc, ok := mk(shown, rel); ok {
			return fn(doc, shown)
		}
		return nil
	})
}

// fileDoc makes the document for the file at absolute path p, shown as
// rel. Its ID is a hash of p, so indexing the file again replaces it. A
// file that is not regular, is over MaxFileDocBytes, holds a NUL byte (is
// binary) or cannot be read makes no document.
func fileDoc(p, rel string) (WriteReq, bool) {
	info, err := os.Stat(p)
	if err != nil || info.Size() > MaxFileDocBytes || !info.Mode().IsRegular() {
		return WriteReq{}, false
	}
	b, err := os.ReadFile(p)
	if err != nil || bytes.IndexByte(b, 0) >= 0 {
		return WriteReq{}, false
	}
	return WriteReq{Op: OpIndex, ID: fileDocID(p), Source: fileSource(p, rel, b)}, true
}

// DocsFromPaths makes the documents for paths: for a directory, those of
// DocsFromDir(dir, exts); for a file, its own document whatever its type
// (it was named), unless it is binary, too large or not regular, which
// is reported in skipped. A file reached twice makes one document. A path
// that does not exist is an error.
func DocsFromPaths(paths []string, exts []string) (docs []WriteReq, skipped []string, err error) {
	err = WalkPaths(paths, exts, func(d WriteReq, _ string) error {
		docs = append(docs, d)
		return nil
	}, func(p string) { skipped = append(skipped, p) })
	if err != nil {
		return nil, nil, err
	}
	return docs, skipped, nil
}

// WalkPaths is DocsFromPaths as a stream: it calls fn with each document
// and its file's absolute path as it is found, and skipped with each named
// file it cannot index, so a caller can send documents while the walk
// goes on. Every path is checked to exist before any document is made.
// An error from fn stops the walk and is returned.
func WalkPaths(paths []string, exts []string, fn func(doc WriteReq, path string) error, skipped func(path string)) error {
	var sk func(string, string)
	if skipped != nil {
		sk = func(p, _ string) { skipped(p) }
	}
	return WalkPathsExcluding(paths, exts, nil, fn, sk)
}

// WalkPathsExcluding is WalkPaths keeping out of the exclude directories
// (brief's own document storage): a walk passes over them, telling
// skipped why, and a path named at or under one is an error wrapping
// ErrInStorage, found before any document is made.
func WalkPathsExcluding(paths, exts, exclude []string, fn func(doc WriteReq, path string) error, skipped func(path, why string)) error {
	return walkPaths(paths, exts, exclude, fileDoc, fn, skipped)
}

// WalkFilesByPath is WalkPathsExcluding for files kept by path (brief
// index): each doc is a FileRef, with no Source (FileRefSpec), for
// _bulk?brief_files=true.
func WalkFilesByPath(paths, exts, exclude []string, fn func(doc WriteReq, path string) error, skipped func(path, why string)) error {
	return walkPaths(paths, exts, exclude, FileRefSpec, fn, skipped)
}

// docMaker makes the document for the file at absolute path p, shown as
// rel, or reports that the file makes none.
type docMaker func(p, rel string) (WriteReq, bool)

func walkPaths(paths, exts, exclude []string, mk docMaker, fn func(doc WriteReq, path string) error, skipped func(path, why string)) error {
	abss := make([]string, len(paths))
	for i, path := range paths {
		abs, err := filepath.Abs(path)
		if err != nil {
			return err
		}
		if _, err := os.Stat(abs); err != nil {
			return err
		}
		if err := CheckOutside(abs, exclude); err != nil {
			return err
		}
		abss[i] = abs
	}
	seen := map[string]bool{}
	once := func(d WriteReq, p string) error {
		if seen[d.ID] {
			return nil
		}
		seen[d.ID] = true
		return fn(d, p)
	}
	for _, abs := range abss {
		info, err := os.Stat(abs)
		if err != nil {
			return err
		}
		if info.IsDir() {
			if err := walkDirDocs(abs, exts, exclude, mk, once, skipped); err != nil {
				return err
			}
			continue
		}
		if UnderscoreNamed(abs) {
			if skipped != nil {
				skipped(abs, UnderscoreReason)
			}
			continue
		}
		d, ok := mk(abs, filepath.Base(abs))
		if !ok {
			if skipped != nil {
				skipped(abs, fmt.Sprintf("binary, over %d MB, or not a regular file", MaxFileDocBytes>>20))
			}
			continue
		}
		if err := once(d, abs); err != nil {
			return err
		}
	}
	return nil
}
