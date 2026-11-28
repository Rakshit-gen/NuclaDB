package hnsw

import "golang.org/x/sys/cpu"

// NEON kernels in distance_arm64.s. Each takes a length that is a positive
// multiple of 16; the wrappers below do the tail in Go.

//go:noescape
func l2NEON(a, b *float32, n int) float32

//go:noescape
func dotNEON(a, b *float32, n int) float32

func l2(a, b []float32) float32 {
	b = b[:len(a)]
	n := len(a) &^ 15
	var s float32
	if n > 0 {
		s = l2NEON(&a[0], &b[0], n)
	}
	for i := n; i < len(a); i++ {
		d := a[i] - b[i]
		s += d * d
	}
	return s
}

func dot(a, b []float32) float32 {
	b = b[:len(a)]
	n := len(a) &^ 15
	var s float32
	if n > 0 {
		s = dotNEON(&a[0], &b[0], n)
	}
	for i := n; i < len(a); i++ {
		s += a[i] * b[i]
	}
	return s
}

//go:noescape
func l2u8NEON(a, b *byte, n int) uint32

var hasDotProd = cpu.ARM64.HasASIMDDP

// l2u8 is the squared L2 distance between two 8-bit codes.
func l2u8(a, b []byte) uint32 {
	b = b[:len(a)]
	n := 0
	var s uint32
	if hasDotProd {
		n = len(a) &^ 31
		if n > 0 {
			s = l2u8NEON(&a[0], &b[0], n)
		}
	}
	for i := n; i < len(a); i++ {
		d := int32(a[i]) - int32(b[i])
		s += uint32(d * d)
	}
	return s
}
