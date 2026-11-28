//go:build !unix

package hnsw

import (
	"errors"
	"os"
)

func mapBlock(n int) (b []byte, mapped bool) { return make([]byte, n), false }

func unmapBlock([]byte) {}

func mapFile(*os.File, int64, int) ([]byte, error) {
	return nil, errors.New("hnsw: file-backed vectors need unix")
}

func syncBlock([]byte) {}

func remapFile([]byte, *os.File, int64) error { return nil }
