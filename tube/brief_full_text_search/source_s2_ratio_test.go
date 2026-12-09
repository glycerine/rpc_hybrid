package brief

import (
	"bytes"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/klauspost/compress/s2"
)

// TestSourceCompressionRatio measures how S2 shrinks the sources brief
// stores for a directory of files: the documents brief copyin stores
// (fileSource: title, url, path and body as JSON) of the files brief
// would index, each compressed as putSource compresses it. It logs the
// bytes before and after, the ratio, and the time to compress and
// decompress them. Run it on any directory:
//
//	BRIEF_S2_RATIO=~/rpc_hybrid go test -run TestSourceCompressionRatio -v
func TestSourceCompressionRatio(t *testing.T) {
	dir := os.Getenv("BRIEF_S2_RATIO")
	if dir == "" {
		t.Skip("BRIEF_S2_RATIO=dir measures S2's compression of the sources brief stores for dir")
	}
	if strings.HasPrefix(dir, "~/") {
		home, _ := os.UserHomeDir()
		dir = filepath.Join(home, dir[2:])
	}
	dir, err := filepath.Abs(dir)
	if err != nil {
		t.Fatal(err)
	}
	var (
		n, skipped          int
		fileBytes, raw, enc int64
		encT, decT          time.Duration
		scratch, dec        []byte
		// by source size: under 1 KB, under 64 KB, larger
		bucketRaw, bucketEnc [3]int64
		bucketN              [3]int
	)
	err = walkDirDocs(dir, nil, nil, FileRefSpec, func(d WriteReq, p string) error {
		rel, _ := filepath.Rel(dir, p)
		b, err := os.ReadFile(p)
		if err != nil {
			return err
		}
		src := fileSource(p, rel, b)
		t0 := time.Now()
		c := compressSource(src, &scratch)
		t1 := time.Now()
		dec, err = s2.Decode(dec[:cap(dec)], c)
		decT += time.Since(t1)
		encT += t1.Sub(t0)
		if err != nil || !bytes.Equal(dec, src) {
			t.Fatalf("%s: source does not round trip: %v", p, err)
		}
		k := 2
		if len(src) < 1<<10 {
			k = 0
		} else if len(src) < 64<<10 {
			k = 1
		}
		bucketN[k]++
		bucketRaw[k] += int64(len(src))
		bucketEnc[k] += int64(len(c))
		n++
		fileBytes += int64(len(b))
		raw += int64(len(src))
		enc += int64(len(c))
		return nil
	}, func(string, string) { skipped++ })
	if err != nil {
		t.Fatal(err)
	}
	if n == 0 {
		t.Fatalf("%s: no files brief would index (%d skipped)", dir, skipped)
	}
	mb := func(b int64) float64 { return float64(b) / 1e6 }
	ratio := func(r, e int64) float64 { return float64(r) / float64(max(e, 1)) }
	t.Logf("%s: %d files (%d skipped), %.2f MB of them", dir, n, skipped, mb(fileBytes))
	t.Logf("sources %.2f MB, S2-compressed %.2f MB: %.2fx", mb(raw), mb(enc), ratio(raw, enc))
	t.Logf("compress %v (%.0f MB/s), decompress %v (%.0f MB/s)",
		encT, mb(raw)/max(encT.Seconds(), 1e-9), decT, mb(raw)/max(decT.Seconds(), 1e-9))
	for k, name := range []string{"under 1 KB", "1-64 KB", "64 KB and up"} {
		if bucketN[k] > 0 {
			t.Logf("  sources %s: %d, %.2f MB -> %.2f MB (%.2fx)", name, bucketN[k],
				mb(bucketRaw[k]), mb(bucketEnc[k]), ratio(bucketRaw[k], bucketEnc[k]))
		}
	}
}
