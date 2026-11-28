//go:build !linux

package main

import "os/exec"

// dieWithParent is a no-op here. Known limit: if nucladb-cli is killed
// with SIGKILL, the quickstart server keeps running.
func dieWithParent(*exec.Cmd) {}
