package hnsw

import (
	"os"
	"sync"
	"unsafe"
)

// arena hands out the graph's vector and layer-0 link blocks. On unix they
// are anonymous mmaps, outside the Go heap: the blocks hold no pointers,
// so the GC has nothing to scan in them, and keeping them off the heap
// stops them from counting toward the heap goal. With them on the heap,
// GOGC=100 let a 1M-vector graph (about 0.65 GB of blocks) grow to 2x
// that before collecting. A cleanup on the Graph unmaps them once nothing
// references it, so nothing may hold a slice into a block (g.vec,
// g.links) past the graph's last use; Compact keeps its source alive for
// that reason.
//
// With a file (see Config.VectorDir), vector blocks are instead shared
// mappings of an unlinked file: release writes a block back and drops its
// pages from memory, and reads fault them back in from the page cache.
type arena struct {
	mu     sync.Mutex
	mapped [][]byte
	file   *os.File
	size   int64
	offset map[*byte]int64 // file block -> its offset in file
}

func (a *arena) bytes(n int) []byte {
	b, mapped := mapBlock(n)
	if mapped {
		a.mu.Lock()
		a.mapped = append(a.mapped, b)
		a.mu.Unlock()
	}
	return b
}

// float32s returns an empty, zeroed slice with capacity n.
func (a *arena) float32s(n int) []float32 {
	b := a.bytes(4 * n)
	return unsafe.Slice((*float32)(unsafe.Pointer(&b[0])), n)[:0]
}

// fileBytes is bytes backed by a's file, or by memory when a has no file
// or the file can't be mapped.
func (a *arena) fileBytes(n int) []byte {
	var b []byte
	a.mu.Lock()
	if a.file != nil {
		if m, err := mapFile(a.file, a.size, n); err == nil {
			b = m
			a.mapped = append(a.mapped, b)
			a.offset[&b[0]] = a.size
			a.size += int64(len(b))
		}
	}
	a.mu.Unlock()
	if b == nil {
		return a.bytes(n)
	}
	return b
}

// fileFloat32s is float32s backed by a's file when it has one.
func (a *arena) fileFloat32s(n int) []float32 {
	b := a.fileBytes(4 * n)
	return unsafe.Slice((*float32)(unsafe.Pointer(&b[0])), n)[:0]
}

// fileUint32s is uint32s backed by a's file when it has one.
func (a *arena) fileUint32s(n int) []uint32 {
	b := a.fileBytes(4 * n)
	return unsafe.Slice((*uint32)(unsafe.Pointer(&b[0])), n)[:0]
}

// flush writes every file block back, so their pages are clean: still in
// memory, but the OS can drop them under pressure instead of swapping.
func (a *arena) flush() {
	a.mu.Lock()
	defer a.mu.Unlock()
	for _, b := range a.mapped {
		if _, ok := a.offset[&b[0]]; ok {
			syncBlock(b)
		}
	}
}

// release writes a file block back and drops its pages from memory. The
// block keeps its address and contents. Blocks not from the file are left
// alone.
func (a *arena) release(block []float32) {
	if cap(block) == 0 {
		return
	}
	b := unsafe.Slice((*byte)(unsafe.Pointer(unsafe.SliceData(block[:1]))), 4*cap(block))
	a.mu.Lock()
	defer a.mu.Unlock()
	if off, ok := a.offset[&b[0]]; ok {
		_ = remapFile(b, a.file, off)
	}
}

// fileOffset returns where a block from fileFloat32s starts in the file,
// or false for a block in memory.
func (a *arena) fileOffset(block []float32) (int64, bool) {
	if cap(block) == 0 {
		return 0, false
	}
	p := (*byte)(unsafe.Pointer(unsafe.SliceData(block[:1])))
	a.mu.Lock()
	defer a.mu.Unlock()
	off, ok := a.offset[p]
	return off, ok
}

// useFile backs later vector blocks with an unlinked file in dir.
func (a *arena) useFile(dir string) error {
	f, err := os.CreateTemp(dir, ".vectors-*")
	if err != nil {
		return err
	}
	// Unlinked at once: the space is freed when the graph is, or when the
	// process dies. The file is scratch; snapshots and the WAL hold the
	// vectors durably.
	_ = os.Remove(f.Name())
	a.mu.Lock()
	a.file, a.offset = f, map[*byte]int64{}
	a.mu.Unlock()
	return nil
}

// uint32s returns an empty, zeroed slice with capacity n.
func (a *arena) uint32s(n int) []uint32 {
	b := a.bytes(4 * n)
	return unsafe.Slice((*uint32)(unsafe.Pointer(&b[0])), n)[:0]
}

func (a *arena) free() {
	for _, b := range a.mapped {
		unmapBlock(b)
	}
	a.mapped = nil
	if a.file != nil {
		_ = a.file.Close()
		a.file = nil
	}
}
