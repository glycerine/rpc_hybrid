//go:build unix

package brief

import (
	"io/fs"
	"syscall"
)

// allocBytes: the disk space fi's file takes (its allocated blocks, as
// du counts them), less than its size when sparse or preallocated and
// unwritten.
func allocBytes(fi fs.FileInfo) int64 {
	if st, ok := fi.Sys().(*syscall.Stat_t); ok {
		return int64(st.Blocks) * 512
	}
	return fi.Size()
}
