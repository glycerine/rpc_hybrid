//go:build !unix

package brief

import "os/exec"

func setProcessGroup(cmd *exec.Cmd) {}

// killProcessGroup ends cmd's process (not those it started).
func killProcessGroup(cmd *exec.Cmd) {
	if cmd.Process != nil {
		cmd.Process.Kill()
	}
}
