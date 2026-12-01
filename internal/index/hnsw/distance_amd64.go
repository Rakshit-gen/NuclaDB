package hnsw

import "golang.org/x/sys/cpu"

// AVX2/FMA kernels in distance_amd64.s. Each takes a length that is a
// positive multiple of 32; the wrappers below do the tail in Go. CPUs
// without AVX2 and FMA use the portable loops.

//go:noescape
func l2AVX2(a, b *float32, n int) float32

//go:noescape
func dotAVX2(a, b *float32, n int) float32

var useAVX2 = cpu.X86.HasAVX2 && cpu.X86.HasFMA

func l2(a, b []float32) float32 {
	if !useAVX2 {
		return l2Go(a, b)
	}
	b = b[:len(a)]
	n := len(a) &^ 31
	var s float32
	if n > 0 {
		s = l2AVX2(&a[0], &b[0], n)
	}
	for i := n; i < len(a); i++ {
		d := a[i] - b[i]
		s += d * d
	}
	return s
}

func dot(a, b []float32) float32 {
	if !useAVX2 {
		return dotGo(a, b)
	}
	b = b[:len(a)]
	n := len(a) &^ 31
	var s float32
	if n > 0 {
		s = dotAVX2(&a[0], &b[0], n)
	}
	for i := n; i < len(a); i++ {
		s += a[i] * b[i]
	}
	return s
}

func l2u8(a, b []byte) uint32 { return l2u8Go(a, b) }
