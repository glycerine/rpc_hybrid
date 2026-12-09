package brief

import (
	"bytes"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"
)

// TestSourceCompressionRatio measures how the source codecs shrink the
// sources brief stores for a directory of files: the documents brief
// copyin stores (fileSource: title, url, path and body as JSON) of the
// files brief would index, each compressed as putSource compresses it,
// by each codec in BRIEF_SOURCE_CODECS (default "s2,zstd:07"). For each
// it logs the bytes after, the ratio (overall and by source size), and
// the time to compress and decompress them. Run it on any directory:
//
//	BRIEF_S2_RATIO=~/rpc_hybrid go test -run TestSourceCompressionRatio -v
func TestSourceCompressionRatio(t *testing.T) {
	dir := os.Getenv("BRIEF_S2_RATIO")
	if dir == "" {
		t.Skip("BRIEF_S2_RATIO=dir measures the source codecs' compression of the sources brief stores for dir")
	}
	if strings.HasPrefix(dir, "~/") {
		home, _ := os.UserHomeDir()
		dir = filepath.Join(home, dir[2:])
	}
	dir, err := filepath.Abs(dir)
	if err != nil {
		t.Fatal(err)
	}
	names := strings.Split(os.Getenv("BRIEF_SOURCE_CODECS"), ",")
	if names[0] == "" {
		names = []string{"s2", "zstd:07"}
	}
	var srcs [][]byte
	var fileBytes, raw int64
	skipped := 0
	err = walkDirDocs(dir, nil, nil, FileRefSpec, func(d WriteReq, p string) error {
		rel, _ := filepath.Rel(dir, p)
		b, err := os.ReadFile(p)
		if err != nil {
			return err
		}
		src := fileSource(p, rel, b)
		srcs = append(srcs, src)
		fileBytes += int64(len(b))
		raw += int64(len(src))
		return nil
	}, func(string, string) { skipped++ })
	if err != nil {
		t.Fatal(err)
	}
	if len(srcs) == 0 {
		t.Fatalf("%s: no files brief would index (%d skipped)", dir, skipped)
	}
	mb := func(b int64) float64 { return float64(b) / 1e6 }
	ratio := func(r, e int64) float64 { return float64(r) / float64(max(e, 1)) }
	rate := func(d time.Duration) float64 { return mb(raw) / max(d.Seconds(), 1e-9) }
	t.Logf("%s: %d files (%d skipped), %.2f MB of them; sources %.2f MB", dir, len(srcs), skipped, mb(fileBytes), mb(raw))
	sizeClass := func(n int) int {
		switch {
		case n < 1<<10:
			return 0
		case n < 64<<10:
			return 1
		}
		return 2
	}
	for _, name := range names {
		c, err := parseSourceCodec(name)
		if err != nil {
			t.Fatal(err)
		}
		defer c.close()
		var (
			enc                  int64
			encT, decT           time.Duration
			scratch              []byte
			bucketRaw, bucketEnc [3]int64
			bucketN              [3]int
		)
		for _, src := range srcs {
			t0 := time.Now()
			b, vtyp := c.compress(src, &scratch)
			t1 := time.Now()
			dec, err := decompressSource(b, vtyp)
			decT += time.Since(t1)
			encT += t1.Sub(t0)
			if err != nil || !bytes.Equal(dec, src) {
				t.Fatalf("%s: a source does not round trip: %v", name, err)
			}
			k := sizeClass(len(src))
			bucketN[k]++
			bucketRaw[k] += int64(len(src))
			bucketEnc[k] += int64(len(b))
			enc += int64(len(b))
		}
		t.Logf("%-8s %.2f MB (%.2fx); compress %v (%.0f MB/s), decompress %v (%.0f MB/s)",
			name, mb(enc), ratio(raw, enc), encT.Round(time.Millisecond), rate(encT), decT.Round(time.Millisecond), rate(decT))
		for k, class := range []string{"under 1 KB", "1-64 KB", "64 KB and up"} {
			if bucketN[k] > 0 {
				t.Logf("         sources %s: %d, %.2f MB -> %.2f MB (%.2fx)", class, bucketN[k],
					mb(bucketRaw[k]), mb(bucketEnc[k]), ratio(bucketRaw[k], bucketEnc[k]))
			}
		}
	}
}
