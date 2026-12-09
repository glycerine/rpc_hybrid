//go:build unix

package brief

import (
	"os/exec"
	"syscall"
)

// setProcessGroup puts cmd in a process group of its own, so that
// killProcessGroup ends it and the processes it starts (OSD's node
// starts workers).
func setProcessGroup(cmd *exec.Cmd) {
	cmd.SysProcAttr = &syscall.SysProcAttr{Setpgid: true}
}

// killProcessGroup ends cmd's process group: SIGTERM, which OSD handles
// by shutting down.
func killProcessGroup(cmd *exec.Cmd) {
	if cmd.Process != nil {
		syscall.Kill(-cmd.Process.Pid, syscall.SIGTERM)
	}
}
