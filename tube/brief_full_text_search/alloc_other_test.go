//go:build !unix

package brief

import "io/fs"

// allocBytes: fi's size (allocated blocks are not read here).
func allocBytes(fi fs.FileInfo) int64 { return fi.Size() }
