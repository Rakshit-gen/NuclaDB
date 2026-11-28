package main

import (
	"os/exec"
	"syscall"
)

// dieWithParent has the kernel kill the server if this process dies
// without a chance to clean up, such as on kill -9.
func dieWithParent(cmd *exec.Cmd) {
	cmd.SysProcAttr = &syscall.SysProcAttr{Pdeathsig: syscall.SIGKILL}
}
