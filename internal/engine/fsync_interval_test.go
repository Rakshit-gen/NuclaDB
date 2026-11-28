package engine

import (
	"errors"
	"os"
	"path/filepath"
	"testing"
	"time"

	"github.com/Rakshit-gen/nucladb/internal/index/hnsw"
)

func TestFsyncIntervalTenant(t *testing.T) {
	dir := t.TempDir()
	s, err := OpenStore(dir, hnsw.Config{Dim: 2, Seed: 1})
	if err != nil {
		t.Fatal(err)
	}
	if err := s.CreateTenantWithIndex("bad", Quota{}, IndexSpec{Dim: 2, Fsync: "sometimes"}); !errors.Is(err, ErrBadIndexSpec) {
		t.Fatalf("fsync=sometimes: got %v, want ErrBadIndexSpec", err)
	}
	if err := s.CreateTenantWithIndex("fast", Quota{}, IndexSpec{Dim: 2, Fsync: "interval"}); err != nil {
		t.Fatal(err)
	}
	if err := s.CreateTenantWithIndex("safe", Quota{}, IndexSpec{Dim: 2}); err != nil {
		t.Fatal(err)
	}
	// An always tenant's index.json is unchanged, so older versions read it.
	b, err := os.ReadFile(filepath.Join(dir, "safe", indexFile))
	if err != nil || string(b) != `{"dim":2,"metric":"cosine","index":"hnsw"}` {
		t.Fatalf("safe index.json = %s, %v", b, err)
	}
	tn, err := s.acquire("fast")
	if err != nil {
		t.Fatal(err)
	}
	e := tn.engine
	if e.syncEvery != DefaultFsyncInterval {
		t.Fatalf("interval tenant opened with syncEvery %v", e.syncEvery)
	}
	for i := range 50 {
		if err := e.Insert(uint64(i), []float32{1, float32(i)}, nil); err != nil {
			t.Fatal(err)
		}
	}
	if err := e.Snapshot(); err != nil { // rotates the WAL: the new writer must keep the mode
		t.Fatal(err)
	}
	if err := e.Insert(99, []float32{1, 2}, nil); err != nil {
		t.Fatal(err)
	}
	if e.w.SyncInterval() != DefaultFsyncInterval {
		t.Fatal("writer after a snapshot fsynced inline: interval mode was lost")
	}
	tn.use.RUnlock()
	if err := s.Close(); err != nil {
		t.Fatal(err)
	}

	s, err = OpenStore(dir, hnsw.Config{Dim: 2, Seed: 1})
	if err != nil {
		t.Fatal(err)
	}
	defer s.Close()
	for id, want := range map[string]string{"fast": "interval", "safe": "always"} {
		spec, err := s.IndexOf(id)
		if err != nil || spec.Fsync != want {
			t.Fatalf("%s after restart: fsync %q, %v; want %q", id, spec.Fsync, err, want)
		}
	}
	if st, err := s.Stats("fast"); err != nil || st.VectorCount != 51 {
		t.Fatalf("fast has %d vectors after restart, %v; want 51", st.VectorCount, err)
	}
}

func BenchmarkSingleInsert(b *testing.B) {
	for _, mode := range []string{"always", "interval"} {
		b.Run(mode, func(b *testing.B) {
			s, err := OpenStore(b.TempDir(), hnsw.Config{Dim: 128, Seed: 1})
			if err != nil {
				b.Fatal(err)
			}
			defer s.Close()
			if err := s.CreateTenantWithIndex("t", Quota{}, IndexSpec{Dim: 128, Fsync: mode}); err != nil {
				b.Fatal(err)
			}
			tn, err := s.acquire("t")
			if err != nil {
				b.Fatal(err)
			}
			defer tn.use.RUnlock()
			e := tn.engine
			v := make([]float32, 128)
			start := time.Now()
			for i := range b.N {
				v[i%128] = float32(i)
				if err := e.Insert(uint64(i), v, nil); err != nil {
					b.Fatal(err)
				}
			}
			b.ReportMetric(float64(b.N)/time.Since(start).Seconds(), "writes/s")
		})
	}
}
