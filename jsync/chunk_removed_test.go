package jsync

import (
	"math/rand"
	"os"
	"path/filepath"
	"testing"
	"time"
)

// A file removed while ChunkFile2 chunks it (brief removes an abandoned
// copy's view directory) must give an error or a result, never a panic in
// a worker goroutine that takes the whole process down.
func TestChunkFile2_FileRemovedMidway(t *testing.T) {
	dir := t.TempDir()
	r := rand.New(rand.NewSource(1))
	data := make([]byte, 8<<20)
	r.Read(data)
	for i := 0; i < 40; i++ {
		path := filepath.Join(dir, "LARGE.VLOG")
		if err := os.WriteFile(path, data, 0644); err != nil {
			t.Fatal(err)
		}
		done := make(chan struct{})
		go func() {
			defer close(done)
			time.Sleep(time.Duration(r.Intn(3000)) * time.Microsecond)
			os.Remove(path)
		}()
		precis, chunks, err := ChunkFile2("h", path, 0, 4)
		<-done
		if err == nil && precis != nil && precis.FileSize > 0 && (chunks == nil || len(chunks.Chunks) == 0) {
			t.Fatalf("round %d: no error and no chunks for %d bytes", i, precis.FileSize)
		}
	}
}
