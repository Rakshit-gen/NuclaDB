package replication

import (
	"context"
	"fmt"
	"math/rand/v2"
	"testing"
	"time"

	"github.com/Rakshit-gen/nucladb/internal/engine"
	"github.com/Rakshit-gen/nucladb/internal/index/hnsw"
)

// BenchmarkCatchUp times a replica catching up on 500 writes that span a
// leader snapshot, over a 20,000-vector, 128-dimension tenant: by snapshot
// (no WAL archives) or from archives.
func BenchmarkCatchUp(b *testing.B) {
	const base, missed, dim = 20000, 500, 128
	cfg := hnsw.Config{Dim: dim, M: 16, EfConstruction: 100, Metric: hnsw.L2(), Seed: 1}
	rng := rand.New(rand.NewPCG(1, 2))
	vec := func() []float32 {
		v := make([]float32, dim)
		for i := range v {
			v[i] = rng.Float32()
		}
		return v
	}
	batch := func(e *engine.Engine, from, n int) {
		items := make([]engine.InsertItem, n)
		for i := range items {
			items[i] = engine.InsertItem{ID: uint64(from + i), Vector: vec()}
		}
		if err := e.InsertBatch(items); err != nil {
			b.Fatal(err)
		}
	}
	for _, retention := range []int64{0, 64 << 20} {
		name := "snapshot"
		if retention > 0 {
			name = "archives"
		}
		b.Run(name, func(b *testing.B) {
			for range b.N {
				b.StopTimer()
				leader, err := engine.Open(b.TempDir(), cfg)
				if err != nil {
					b.Fatal(err)
				}
				leader.SetWALRetention(retention)
				replica, err := engine.Open(b.TempDir(), cfg)
				if err != nil {
					b.Fatal(err)
				}
				ctx, cancel := context.WithCancel(context.Background())
				addr := startServerB(b, ctx, leader)
				batch(leader, 1, base)
				catchUp(b, addr, replica, base)
				for i := 0; i < missed; i++ {
					batch(leader, base+1+i, 1)
					if i == missed/2 {
						if err := leader.Snapshot(); err != nil {
							b.Fatal(err)
						}
					}
				}
				b.StartTimer()
				catchUp(b, addr, replica, base+missed)
				b.StopTimer()
				cancel()
				_ = replica.Close()
				_ = leader.Close()
			}
		})
	}
}

func startServerB(b *testing.B, ctx context.Context, e *engine.Engine) string {
	ln, err := listen()
	if err != nil {
		b.Fatal(err)
	}
	go func() { _ = Serve(ctx, ln, e) }()
	b.Cleanup(func() { _ = ln.Close() })
	return ln.Addr().String()
}

func catchUp(b *testing.B, addr string, e *engine.Engine, want int) {
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan struct{})
	go func() { _ = Follow(ctx, addr, e); close(done) }()
	for deadline := time.Now().Add(time.Minute); e.Len() != want; time.Sleep(time.Millisecond) {
		if time.Now().After(deadline) {
			b.Fatal(fmt.Sprintf("replica at %d, want %d", e.Len(), want))
		}
	}
	cancel()
	<-done
}
