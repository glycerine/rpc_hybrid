package jsync

import (
	"fmt"
	"os"
	"path/filepath"
	"sync"
	"testing"
)

// A file removed while ParallelWalk lists its directory is left out of the
// listing. parallelwalk hands the walk's callback the lstat error with no
// FileInfo, and the callback used the FileInfo first: a nil dereference
// that took down the process (a taker's leftover goroutine removed files
// from a directory that the next take was walking).
func TestParallelWalkWhileFilesVanish(t *testing.T) {
	for round := 0; round < 20; round++ {
		root := t.TempDir()
		var paths []string
		for d := 0; d < 40; d++ {
			dir := filepath.Join(root, fmt.Sprintf("d%02d", d))
			if err := os.Mkdir(dir, 0700); err != nil {
				t.Fatal(err)
			}
			for f := 0; f < 100; f++ {
				p := filepath.Join(dir, fmt.Sprintf("f%03d", f))
				if err := os.WriteFile(p, nil, 0600); err != nil {
					t.Fatal(err)
				}
				paths = append(paths, p)
			}
		}
		var removers sync.WaitGroup
		for w := 0; w < 4; w++ {
			removers.Add(1)
			go func(w int) {
				defer removers.Done()
				for i := w; i < len(paths); i += 4 {
					os.Remove(paths[i])
				}
			}(w)
		}
		// What it lists depends on the race; that it returns is the test.
		NewDirIter().ParallelWalk(root)
		removers.Wait()
	}
}
