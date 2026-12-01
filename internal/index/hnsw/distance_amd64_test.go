package hnsw

import "testing"

// TestKernelsMatchPortable only checks the AVX2 kernels on a CPU that has
// them; say which path ran, and check the fallback too.
func TestAVX2Fallback(t *testing.T) {
	t.Logf("AVX2+FMA kernels in use: %v", useAVX2)
	if !useAVX2 {
		return
	}
	useAVX2 = false
	defer func() { useAVX2 = true }()
	TestKernelsMatchPortable(t)
}
