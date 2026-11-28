package hnsw

import (
	"fmt"
	"math/rand"
	"testing"
)

func TestL2u8(t *testing.T) {
	rng := rand.New(rand.NewSource(1))
	for _, n := range []int{1, 31, 32, 33, 64, 128, 384, 1000, 4096} {
		a, b := make([]byte, n), make([]byte, n)
		for i := range a {
			a[i], b[i] = byte(rng.Intn(256)), byte(rng.Intn(256))
		}
		a[0], b[0] = 255, 0
		if got, want := l2u8(a, b), l2u8Go(a, b); got != want {
			t.Fatalf("n=%d: got %d, want %d", n, got, want)
		}
	}
}

func BenchmarkL2u8(b *testing.B) {
	x, y := make([]byte, 128), make([]byte, 128)
	for i := range x {
		x[i], y[i] = byte(i), byte(3*i)
	}
	var s uint32
	for range b.N {
		s += l2u8(x, y)
	}
	_ = s
}

// TestSQRecall builds the SIFT-small graph in both modes and checks SQ
// search finds about what plain search does.
func TestSQRecall(t *testing.T) {
	vecs := loadFvecs(t, "../../../bench/data/siftsmall/siftsmall_base.fvecs")
	qs := loadFvecs(t, "../../../bench/data/siftsmall/siftsmall_query.fvecs")
	plain := New(Config{Dim: 128, M: 16, EfConstruction: 100, Metric: L2(), Seed: 1})
	sq := New(Config{Dim: 128, M: 16, EfConstruction: 100, Metric: L2(), Seed: 1, SQ: true, VectorDir: t.TempDir()})
	for i, v := range vecs {
		_ = plain.Insert(uint64(i), v)
		_ = sq.Insert(uint64(i), v)
	}
	for _, ef := range []int{10, 15, 20, 30, 50, 200} {
		var same, plainSame, total int
		for _, q := range qs {
			truth, _ := plain.ExactSearch(q, plain.IDs(), 10)
			want := map[uint64]bool{}
			for _, r := range truth {
				want[r.ID] = true
			}
			got, err := sq.Search(q, 10, ef)
			if err != nil {
				t.Fatal(err)
			}
			for _, r := range got {
				if want[r.ID] {
					same++
				}
			}
			pg, _ := plain.Search(q, 10, ef)
			for _, r := range pg {
				if want[r.ID] {
					plainSame++
				}
			}
			total += len(truth)
		}
		recall, plainRecall := float64(same)/float64(total), float64(plainSame)/float64(total)
		t.Logf("ef %d: SQ recall@10 %.3f, plain %.3f", ef, recall, plainRecall)
		if recall < plainRecall-0.02 {
			t.Fatalf("ef %d: SQ recall %.3f, plain %.3f", ef, recall, plainRecall)
		}
	}
}

func BenchmarkSearchSQSIFTSmall(b *testing.B) {
	vecs := loadFvecs(b, "../../../bench/data/siftsmall/siftsmall_base.fvecs")
	queries := loadFvecs(b, "../../../bench/data/siftsmall/siftsmall_query.fvecs")
	g := New(Config{Dim: 128, M: 16, EfConstruction: 100, Metric: L2(), Seed: 1, SQ: true, VectorDir: b.TempDir()})
	for i, v := range vecs {
		_ = g.Insert(uint64(i), v)
	}
	for _, ef := range []int{10, 30, 50, 200} {
		b.Run(fmt.Sprint("ef", ef), func(b *testing.B) {
			for i := range b.N {
				if _, err := g.Search(queries[i%len(queries)], 10, ef); err != nil {
					b.Fatal(err)
				}
			}
		})
	}
}

// TestSQRecallEmbeddings is TestSQRecall on clustered unit vectors with
// cosine, closer to text embeddings than SIFT's whole numbers.
func TestSQRecallEmbeddings(t *testing.T) {
	rng := rand.New(rand.NewSource(1))
	const n, dim = 5100, 384
	centers := make([][]float32, 50)
	for c := range centers {
		centers[c] = make([]float32, dim)
		for j := range centers[c] {
			centers[c][j] = float32(rng.NormFloat64())
		}
	}
	vecs := make([][]float32, n)
	for i := range vecs {
		c := centers[rng.Intn(len(centers))]
		vecs[i] = make([]float32, dim)
		for j := range vecs[i] {
			vecs[i][j] = c[j] + 0.8*float32(rng.NormFloat64())
		}
	}
	base, qs := vecs[:5000], vecs[5000:]
	plain := New(Config{Dim: dim, M: 16, EfConstruction: 100, Metric: Cosine(), Seed: 1})
	sq := New(Config{Dim: dim, M: 16, EfConstruction: 100, Metric: Cosine(), Seed: 1, SQ: true})
	for i, v := range base {
		_ = plain.Insert(uint64(i), v)
		_ = sq.Insert(uint64(i), v)
	}
	for _, ef := range []int{10, 50, 200} {
		var same, plainSame, total int
		for _, q := range qs {
			truth, _ := plain.ExactSearch(q, plain.IDs(), 10)
			want := map[uint64]bool{}
			for _, r := range truth {
				want[r.ID] = true
			}
			got, _ := sq.Search(q, 10, ef)
			pg, _ := plain.Search(q, 10, ef)
			for _, r := range got {
				if want[r.ID] {
					same++
				}
			}
			for _, r := range pg {
				if want[r.ID] {
					plainSame++
				}
			}
			total += len(truth)
		}
		recall, plainRecall := float64(same)/float64(total), float64(plainSame)/float64(total)
		t.Logf("ef %d: SQ recall@10 %.3f, plain %.3f", ef, recall, plainRecall)
		if recall < plainRecall-0.02 {
			t.Fatalf("ef %d: SQ recall %.3f, plain %.3f", ef, recall, plainRecall)
		}
	}
}

// TestReadVecMatchesMapping checks that pread sees what writes through the
// mapping stored, including an overwrite by a reinsert.
func TestReadVecMatchesMapping(t *testing.T) {
	g := New(Config{Dim: 8, M: 8, EfConstruction: 32, Metric: L2(), Seed: 1, SQ: true, VectorDir: t.TempDir()})
	vec := func(i, k int) []float32 {
		v := make([]float32, 8)
		for j := range v {
			v[j] = float32(i*k + j)
		}
		return v
	}
	for i := range 3000 {
		if err := g.Insert(uint64(i), vec(i, 1)); err != nil {
			t.Fatal(err)
		}
	}
	if err := g.Insert(7, vec(7, 3)); err != nil {
		t.Fatal(err)
	}
	buf := make([]float32, 8)
	for _, id := range []uint64{0, 7, 1500, 2999} {
		slot := g.slots[id]
		got, want := g.readVec(slot, buf), g.vec(slot)
		if &got[0] == &want[0] {
			t.Fatal("readVec read through the mapping, not the file")
		}
		for j := range want {
			if got[j] != want[j] {
				t.Fatalf("id %d: readVec %v, mapping %v", id, got, want)
			}
		}
	}
}
