package hnsw

import (
	"math/rand"
	"sort"
	"testing"
)

// TestHeaps checks both heaps, and replaceTop, against sorting.
func TestHeaps(t *testing.T) {
	rng := rand.New(rand.NewSource(1))
	for trial := 0; trial < 200; trial++ {
		n := 1 + rng.Intn(60)
		k := 1 + rng.Intn(n)
		var all []float32
		mn, mx := &minHeap{}, &maxHeap{}
		for i := 0; i < n; i++ {
			d := float32(rng.Intn(20)) // repeats on purpose
			all = append(all, d)
			mn.push(candidate{id: uint32(i), dist: d})
			if mx.Len() < k {
				mx.push(candidate{id: uint32(i), dist: d})
			} else if d < (*mx)[0].dist {
				mx.replaceTop(candidate{id: uint32(i), dist: d})
			}
		}
		sort.Slice(all, func(i, j int) bool { return all[i] < all[j] })
		for i := 0; i < n; i++ {
			if got := mn.pop().dist; got != all[i] {
				t.Fatalf("minHeap pop %d = %v, want %v", i, got, all[i])
			}
		}
		for i := k - 1; i >= 0; i-- {
			if got := mx.pop().dist; got != all[i] {
				t.Fatalf("maxHeap kept the wrong %d smallest: got %v, want %v", k, got, all[i])
			}
		}
	}
}
