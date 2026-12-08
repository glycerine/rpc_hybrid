//go:build !unix

package main

// lockDataDir: no advisory file lock here; one brief serve a directory is
// up to the operator.
func lockDataDir(dir string) (unlock func(), err error) {
	return func() {}, nil
}
