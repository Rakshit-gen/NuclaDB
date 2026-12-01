package engine

import (
	"fmt"
	"math/rand/v2"
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

// Benchmarks for the write and filtered-search paths that also compile
// against v1.0.0, so a change can be compared with the release:
//
//	go test -run '^$' -bench 'ConcurrentInsert|FilterSelectivity' -count 6 ./internal/engine

// BenchmarkConcurrentInsert measures durable (fsync on every commit)
// single-vector inserts from c concurrent clients into a 5K-vector tenant.
func BenchmarkConcurrentInsert(b *testing.B) {
	const dim = 128
	for _, c := range []int{1, 8, 32} {
		b.Run(fmt.Sprintf("clients=%d", c), func(b *testing.B) {
			cfg := testConfig()
			cfg.Dim = dim
			e, err := Open(b.TempDir(), cfg)
			if err != nil {
				b.Fatal(err)
			}
			defer e.Close()
			r := rand.New(rand.NewPCG(1, 1))
			items := make([]InsertItem, 5000)
			for i := range items {
				items[i] = InsertItem{ID: uint64(i + 1), Vector: randVec(r, dim)}
			}
			if err := e.InsertBatch(items); err != nil {
				b.Fatal(err)
			}
			vecs := make([][]float32, 1024)
			for i := range vecs {
				vecs[i] = randVec(r, dim)
			}
			var next atomic.Uint64
			next.Store(1 << 20)
			var wg sync.WaitGroup
			b.ResetTimer()
			start := time.Now()
			per := b.N / c
			for w := 0; w < c; w++ {
				n := per
				if w == 0 {
					n += b.N % c
				}
				wg.Add(1)
				go func() {
					defer wg.Done()
					for range n {
						id := next.Add(1)
						if err := e.Insert(id, vecs[id%1024], map[string]string{"k": "v"}); err != nil {
							b.Error(err)
							return
						}
					}
				}()
			}
			wg.Wait()
			b.ReportMetric(float64(b.N)/time.Since(start).Seconds(), "writes/s")
		})
	}
}

// BenchmarkFilterSelectivity runs eq-filtered searches matching 0.1% to
// 50% of 50K vectors and reports recall@10 against an exact filtered scan.
func BenchmarkFilterSelectivity(b *testing.B) {
	const n, dim = 50000, 64
	cfg := testConfig()
	cfg.Dim = dim
	e, err := Open(b.TempDir(), cfg)
	if err != nil {
		b.Fatal(err)
	}
	defer e.Close()
	r := rand.New(rand.NewPCG(7, 7))
	every := []struct {
		name string
		mod  int
	}{{"0.1%", 1000}, {"1%", 100}, {"5%", 20}, {"20%", 5}, {"50%", 2}}
	vecs := make([][]float32, n)
	items := make([]InsertItem, n)
	for i := range items {
		vecs[i] = randVec(r, dim)
		md := map[string]string{}
		for _, s := range every {
			if i%s.mod == 0 {
				md["s"+s.name] = "1"
			}
		}
		items[i] = InsertItem{ID: uint64(i + 1), Vector: vecs[i], Metadata: md}
	}
	for i := 0; i < n; i += 1000 {
		if err := e.InsertBatch(items[i : i+1000]); err != nil {
			b.Fatal(err)
		}
	}
	queries := make([][]float32, 64)
	for i := range queries {
		queries[i] = randVec(r, dim)
	}
	for _, s := range append(every, struct {
		name string
		mod  int
	}{"none", 1}) {
		filters := []Filter{Eq("s"+s.name, "1")}
		if s.name == "none" {
			filters = nil // unfiltered baseline on the same data
		}
		allow := func(i int) bool { return i%s.mod == 0 }
		b.Run("sel="+s.name, func(b *testing.B) {
			var sum float64
			for _, q := range queries {
				got, err := e.Search(q, 10, 64, filters)
				if err != nil {
					b.Fatal(err)
				}
				sum += recall(got, exact(vecs, q, 10, allow))
			}
			b.ResetTimer()
			for i := 0; b.Loop(); i++ {
				if _, err := e.Search(queries[i%len(queries)], 10, 64, filters); err != nil {
					b.Fatal(err)
				}
			}
			b.ReportMetric(sum/float64(len(queries)), "recall@10")
		})
	}
}
