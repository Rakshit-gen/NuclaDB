//go:build !arm64 && !amd64

package hnsw

func l2(a, b []float32) float32  { return l2Go(a, b) }
func dot(a, b []float32) float32 { return dotGo(a, b) }

func l2u8(a, b []byte) uint32 { return l2u8Go(a, b) }
