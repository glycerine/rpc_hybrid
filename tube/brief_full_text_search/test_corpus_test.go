package brief

import (
	"archive/tar"
	"compress/gzip"
	"io"
	"io/fs"
	"os"
	"path/filepath"
	"strings"
	"testing"
)

// testCorpus is the directory of files the environment variable env
// names, for the tests that measure brief on a corpus (and skips the
// test, with why, when it is unset). It may name a directory, or a
// .tar.gz or .tgz of one (such as test_vectors/corpus.tar.gz, the 20,869
// files of the brief and Quickwit benchmarks), which is unpacked into
// the test's temporary directory: the archive's one top directory, if it
// has one.
func testCorpus(t *testing.T, env, why string) string {
	t.Helper()
	p := os.Getenv(env)
	if p == "" {
		t.Skip(env + "=dir (or a .tar.gz of one) " + why)
	}
	if strings.HasPrefix(p, "~/") {
		home, _ := os.UserHomeDir()
		p = filepath.Join(home, p[2:])
	}
	p, err := filepath.Abs(p)
	if err != nil {
		t.Fatal(err)
	}
	if !strings.HasSuffix(p, ".tar.gz") && !strings.HasSuffix(p, ".tgz") {
		return p
	}
	dir := filepath.Join(t.TempDir(), "corpus")
	if err := untarGz(p, dir); err != nil {
		t.Fatalf("unpacking %s: %v", p, err)
	}
	if es, err := os.ReadDir(dir); err == nil && len(es) == 1 && es[0].IsDir() {
		return filepath.Join(dir, es[0].Name())
	}
	return dir
}

// untarGz unpacks the directories and regular files of the .tar.gz at
// p into dir. A name that would land outside dir is an error; other
// entries (links, devices) are skipped.
func untarGz(p, dir string) error {
	f, err := os.Open(p)
	if err != nil {
		return err
	}
	defer f.Close()
	zr, err := gzip.NewReader(f)
	if err != nil {
		return err
	}
	defer zr.Close()
	tr := tar.NewReader(zr)
	for {
		h, err := tr.Next()
		if err == io.EOF {
			return nil
		}
		if err != nil {
			return err
		}
		name := filepath.FromSlash(h.Name)
		if !filepath.IsLocal(name) {
			return &fs.PathError{Op: "untar", Path: h.Name, Err: fs.ErrInvalid}
		}
		dst := filepath.Join(dir, name)
		switch h.Typeflag {
		case tar.TypeDir:
			if err := os.MkdirAll(dst, 0o700); err != nil {
				return err
			}
		case tar.TypeReg:
			if err := os.MkdirAll(filepath.Dir(dst), 0o700); err != nil {
				return err
			}
			out, err := os.OpenFile(dst, os.O_CREATE|os.O_WRONLY|os.O_TRUNC, 0o600)
			if err != nil {
				return err
			}
			_, err = io.Copy(out, tr)
			if cerr := out.Close(); err == nil {
				err = cerr
			}
			if err != nil {
				return err
			}
		}
	}
}
