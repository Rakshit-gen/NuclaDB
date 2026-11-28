//go:build !unix

package engine

import "os"

// lockDir is a no-op here. Known limit: two servers on one data
// directory are not detected on this platform.
func lockDir(string) (*os.File, error) { return nil, nil }
