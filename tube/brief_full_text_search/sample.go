package brief

import (
	"bytes"
	_ "embed"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"io/fs"
	"os"
	"path/filepath"
	"regexp"
	"strings"

	"github.com/glycerine/blake3"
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
// one document per section, so "brief webdemo -local" has something to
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

// MaxFileDocBytes bounds a file indexed by DocsFromDir.
const MaxFileDocBytes = 4 << 20

// DocsFromDir makes one document per text file under dir: title is the
// file name, url its file:// URL, body its content. Hidden files and
// directories, binary files and files over MaxFileDocBytes are skipped.
func DocsFromDir(dir string, exts []string) ([]WriteReq, error) {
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
		return nil, err
	}
	var out []WriteReq
	err = filepath.WalkDir(abs, func(p string, d fs.DirEntry, err error) error {
		if err != nil {
			return err
		}
		if p != abs && strings.HasPrefix(d.Name(), ".") {
			if d.IsDir() {
				return filepath.SkipDir
			}
			return nil
		}
		if d.IsDir() || !want[strings.ToLower(filepath.Ext(p))] {
			return nil
		}
		info, err := d.Info()
		if err != nil || info.Size() > MaxFileDocBytes || !info.Mode().IsRegular() {
			return nil
		}
		b, err := os.ReadFile(p)
		if err != nil || bytes.IndexByte(b, 0) >= 0 {
			return nil
		}
		rel, _ := filepath.Rel(abs, p)
		src, err := json.Marshal(map[string]string{"title": filepath.Base(p), "url": "file://" + p, "path": rel, "body": string(b)})
		if err != nil {
			return nil
		}
		sum := blake3.Sum256([]byte(p))
		out = append(out, WriteReq{Op: OpIndex, ID: hex.EncodeToString(sum[:10]), Source: src})
		return nil
	})
	if err != nil {
		return nil, err
	}
	return out, nil
}
