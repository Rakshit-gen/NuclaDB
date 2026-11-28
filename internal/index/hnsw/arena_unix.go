//go:build unix

package hnsw

import (
	"os"
	"syscall"
	"unsafe"

	"golang.org/x/sys/unix"
)

// mapBlock returns n zeroed bytes from an anonymous mmap, or from the Go
// heap (mapped false) if the mmap fails. Pages are only backed by memory
// once touched, so a mostly empty block costs address space, not RSS.
func mapBlock(n int) (b []byte, mapped bool) {
	b, err := syscall.Mmap(-1, 0, n, syscall.PROT_READ|syscall.PROT_WRITE, syscall.MAP_ANON|syscall.MAP_PRIVATE)
	if err != nil {
		return make([]byte, n), false
	}
	return b, true
}

func unmapBlock(b []byte) { _ = syscall.Munmap(b) }

// mapFile grows f by n bytes at off and maps them shared.
func mapFile(f *os.File, off int64, n int) ([]byte, error) {
	if err := f.Truncate(off + int64(n)); err != nil {
		return nil, err
	}
	return syscall.Mmap(int(f.Fd()), off, n, syscall.PROT_READ|syscall.PROT_WRITE, syscall.MAP_SHARED)
}

// syncBlock writes a shared file mapping's dirty pages back.
func syncBlock(b []byte) { _ = unix.Msync(b, unix.MS_SYNC) }

// remapFile writes b back to f and maps the same file range over it again
// at the same address, which drops b's pages from the process. Unlike
// madvise, this works the same on Linux and macOS.
func remapFile(b []byte, f *os.File, off int64) error {
	if err := unix.Msync(b, unix.MS_SYNC); err != nil {
		return err
	}
	_, err := unix.MmapPtr(int(f.Fd()), off, unsafe.Pointer(&b[0]), uintptr(len(b)), unix.PROT_READ|unix.PROT_WRITE, unix.MAP_SHARED|unix.MAP_FIXED)
	return err
}
