package hnsw

import (
	"errors"
	"math/rand"
	"sort"
	"testing"
)

func randomVector(rng *rand.Rand, dim int) []float32 {
	v := make([]float32, dim)
	for i := range v {
		v[i] = rng.Float32()*2 - 1
	}
	return v
}

// bruteForce returns the true topK nearest neighbors of query under metric,
// used as ground truth to measure the graph's recall.
func bruteForce(vectors map[uint64][]float32, query []float32, metric Metric, topK int) []uint64 {
	type scored struct {
		id   uint64
		dist float32
	}
	all := make([]scored, 0, len(vectors))
	for id, v := range vectors {
		all = append(all, scored{id: id, dist: metric.Distance(query, v)})
	}
	sort.Slice(all, func(i, j int) bool { return all[i].dist < all[j].dist })
	if len(all) > topK {
		all = all[:topK]
	}
	out := make([]uint64, len(all))
	for i, s := range all {
		out[i] = s.id
	}
	return out
}

func recallAt(got, want []uint64) float64 {
	wantSet := make(map[uint64]bool, len(want))
	for _, id := range want {
		wantSet[id] = true
	}
	hit := 0
	for _, id := range got {
		if wantSet[id] {
			hit++
		}
	}
	if len(want) == 0 {
		return 1
	}
	return float64(hit) / float64(len(want))
}

func TestInsertAndSearchExactMatch(t *testing.T) {
	g := New(Config{Dim: 4, Metric: L2(), Seed: 1})
	if err := g.Insert(1, []float32{1, 0, 0, 0}); err != nil {
		t.Fatal(err)
	}
	if err := g.Insert(2, []float32{0, 1, 0, 0}); err != nil {
		t.Fatal(err)
	}
	if err := g.Insert(3, []float32{0, 0, 1, 0}); err != nil {
		t.Fatal(err)
	}

	res, err := g.Search([]float32{1, 0, 0, 0}, 1, 10)
	if err != nil {
		t.Fatal(err)
	}
	if len(res) != 1 || res[0].ID != 1 {
		t.Fatalf("expected exact match id=1, got %+v", res)
	}
}

func TestDimensionMismatch(t *testing.T) {
	g := New(Config{Dim: 4})
	if err := g.Insert(1, []float32{1, 2, 3}); !errors.Is(err, ErrDimensionMismatch) {
		t.Fatalf("expected ErrDimensionMismatch, got %v", err)
	}
	_ = g.Insert(1, []float32{1, 2, 3, 4})
	if _, err := g.Search([]float32{1, 2}, 1, 10); !errors.Is(err, ErrDimensionMismatch) {
		t.Fatalf("expected ErrDimensionMismatch, got %v", err)
	}
}

func TestDeleteExcludesFromSearch(t *testing.T) {
	g := New(Config{Dim: 2, Metric: L2(), Seed: 1})
	_ = g.Insert(1, []float32{0, 0})
	_ = g.Insert(2, []float32{100, 100})

	if err := g.Delete(1); err != nil {
		t.Fatal(err)
	}
	res, err := g.Search([]float32{0, 0}, 2, 10)
	if err != nil {
		t.Fatal(err)
	}
	for _, r := range res {
		if r.ID == 1 {
			t.Fatalf("deleted id=1 still returned in results: %+v", res)
		}
	}
	if err := g.Delete(1); err != ErrNotFound {
		t.Fatalf("expected ErrNotFound on double delete, got %v", err)
	}
}

// TestReinsertPreservesConnectivity guards against a regression where
// re-inserting an id currently occupying g.entryPoint swapped a fresh,
// edge-less node into the graph before the traversal that links it had run,
// leaving every other node unreachable from a future Search.
func TestReinsertPreservesConnectivity(t *testing.T) {
	g := New(Config{Dim: 4, Metric: L2(), Seed: 1})
	for id := uint64(1); id <= 20; id++ {
		v := make([]float32, 4)
		v[id%4] = float32(id)
		if err := g.Insert(id, v); err != nil {
			t.Fatal(err)
		}
	}

	entry := g.ids[g.entryPoint]
	entryVec := make([]float32, 4)
	entryVec[entry%4] = float32(entry)
	if err := g.Insert(entry, entryVec); err != nil {
		t.Fatal(err)
	}

	for id := uint64(1); id <= 20; id++ {
		v := make([]float32, 4)
		v[id%4] = float32(id)
		res, err := g.Search(v, 1, 50)
		if err != nil {
			t.Fatal(err)
		}
		if len(res) != 1 || res[0].ID != id {
			t.Fatalf("id=%d unreachable after re-inserting entry point %d: got %+v", id, entry, res)
		}
	}
}

// TestInsertAfterAllTombstonedIsReachable guards against a regression where
// inserting into a graph whose every existing node is currently tombstoned
// left the new node with zero neighbors (a live node never selects a
// deleted one, see Delete's doc comment) while g.entryPoint stayed pinned to
// a dead node — leaving the new, live node permanently unreachable from
// Search despite existing.
func TestInsertAfterAllTombstonedIsReachable(t *testing.T) {
	g := New(Config{Dim: 4, Metric: L2(), Seed: 1})
	for id := uint64(1); id <= 5; id++ {
		v := make([]float32, 4)
		v[id%4] = float32(id)
		if err := g.Insert(id, v); err != nil {
			t.Fatal(err)
		}
	}
	for id := uint64(1); id <= 5; id++ {
		if err := g.Delete(id); err != nil {
			t.Fatal(err)
		}
	}

	v := []float32{9, 0, 0, 0}
	if err := g.Insert(6, v); err != nil {
		t.Fatal(err)
	}

	res, err := g.Search(v, 1, 50)
	if err != nil {
		t.Fatal(err)
	}
	if len(res) != 1 || res[0].ID != 6 {
		t.Fatalf("id=6 unreachable after inserting into an all-tombstoned graph: got %+v", res)
	}
}

// TestReinsertSameVectorNoSelfLoop guards against a regression where
// re-inserting an id with an unchanged vector let the old node under that
// same id (still present in the graph during the reinsert's own traversal, by
// design — see the comment in Insert) be discovered, at distance 0, as the
// closest possible neighbor of itself. With a small M that self-loop could
// crowd out every real edge, leaving the reinserted node disconnected from
// the rest of the graph despite still being live.
func TestReinsertSameVectorNoSelfLoop(t *testing.T) {
	g := New(Config{Dim: 4, M: 2, Metric: L2(), Seed: 1})
	for id := uint64(1); id <= 10; id++ {
		v := make([]float32, 4)
		v[id%4] = float32(id)
		if err := g.Insert(id, v); err != nil {
			t.Fatal(err)
		}
	}

	v3 := []float32{0, 0, 0, 3}
	for i := 0; i < 5; i++ {
		if err := g.Insert(3, v3); err != nil {
			t.Fatal(err)
		}
	}

	for id := uint64(1); id <= 10; id++ {
		v := make([]float32, 4)
		v[id%4] = float32(id)
		res, err := g.Search(v, 1, 50)
		if err != nil {
			t.Fatal(err)
		}
		if len(res) != 1 || res[0].ID != id {
			t.Fatalf("id=%d unreachable after repeatedly re-inserting id=3: got %+v", id, res)
		}
	}
}

// TestRecallAgainstBruteForce is the core correctness check for the graph:
// on a random dataset, HNSW search with a generous ef should recover the
// large majority of the true nearest neighbors found by brute force.
func TestRecallAgainstBruteForce(t *testing.T) {
	const (
		dim      = 32
		topK     = 10
		nQueries = 50
	)
	for _, tc := range []struct {
		name      string
		cfg       Config
		n, ef     int
		minRecall float64
	}{
		{"hnsw", Config{Dim: dim, M: 16, EfConstruction: 200, Metric: L2(), Seed: 42}, 2000, 100, 0.90},
		// Past pqTrainAt, so the search scans trained codes.
		{"pq", Config{Dim: dim, Metric: L2(), PQ: true}, 6000, 100, 0.90},
		{"pq cosine", Config{Dim: dim, Metric: Cosine(), PQ: true}, 6000, 100, 0.90},
		// Below pqTrainAt every vector is scored, so recall is exact.
		{"pq untrained", Config{Dim: dim, Metric: L2(), PQ: true}, 500, 10, 1},
	} {
		t.Run(tc.name, func(t *testing.T) {
			rng := rand.New(rand.NewSource(42))
			g := New(tc.cfg)

			vectors := make(map[uint64][]float32, tc.n)
			for i := uint64(0); i < uint64(tc.n); i++ {
				v := randomVector(rng, dim)
				vectors[i] = v
				if err := g.Insert(i, v); err != nil {
					t.Fatalf("insert %d: %v", i, err)
				}
			}
			g.pqTraining.Wait()
			if tc.cfg.PQ && (g.pq != nil) != (tc.n >= pqTrainAt) {
				t.Fatalf("trained = %v with %d vectors", g.pq != nil, tc.n)
			}

			var totalRecall float64
			for q := 0; q < nQueries; q++ {
				query := randomVector(rng, dim)
				want := bruteForce(vectors, query, g.cfg.Metric, topK)

				res, err := g.Search(query, topK, tc.ef)
				if err != nil {
					t.Fatal(err)
				}
				got := make([]uint64, len(res))
				for i, r := range res {
					got[i] = r.ID
				}
				totalRecall += recallAt(got, want)
			}

			avgRecall := totalRecall / nQueries
			t.Logf("average recall@%d over %d queries: %.3f", topK, nQueries, avgRecall)
			if avgRecall < tc.minRecall {
				t.Fatalf("recall@%d = %.3f, want >= %.3f", topK, avgRecall, tc.minRecall)
			}
		})
	}
}

func TestConcurrentInsertSearch(t *testing.T) {
	const dim = 8
	for _, tc := range []struct {
		name string
		cfg  Config
		base uint64
	}{
		{"hnsw", Config{Dim: dim, Metric: Cosine(), Seed: 7}, 100},
		// The concurrent inserts cross pqTrainAt, so searches race training.
		{"pq", Config{Dim: dim, Metric: Cosine(), PQ: true}, pqTrainAt - 100},
	} {
		t.Run(tc.name, func(t *testing.T) {
			g := New(tc.cfg)
			rng := rand.New(rand.NewSource(7))

			// Seed with a base set so early searches have something to find.
			for i := uint64(0); i < tc.base; i++ {
				_ = g.Insert(i, randomVector(rng, dim))
			}

			done := make(chan struct{})
			go func() {
				defer close(done)
				r := rand.New(rand.NewSource(99))
				for i := tc.base; i < tc.base+200; i++ {
					_ = g.Insert(i, randomVector(r, dim))
				}
			}()

			r := rand.New(rand.NewSource(123))
			for i := 0; i < 200; i++ {
				if _, err := g.Search(randomVector(r, dim), 5, 20); err != nil {
					t.Fatal(err)
				}
			}
			<-done
		})
	}
}

// Three candidates sit in one tight cluster and one sits off to the side.
// Plain "closest 2" would spend both links on the cluster; the heuristic
// keeps one cluster link and the side one, so search can leave the cluster.
func TestSelectNeighborsSpreadsLinks(t *testing.T) {
	g := New(Config{Dim: 2, M: 2, Metric: L2(), Seed: 1})
	for id, v := range [][]float32{{1, 0}, {1.05, 0}, {1, 0.05}, {0, 1.1}} {
		if err := g.Insert(uint64(id), v); err != nil {
			t.Fatal(err)
		}
	}
	base := []float32{0, 0}
	var cands []candidate
	for slot := range g.ids {
		cands = append(cands, candidate{id: uint32(slot), dist: L2().Distance(base, g.vec(uint32(slot)))})
	}
	sort.Slice(cands, func(i, j int) bool { return cands[i].dist < cands[j].dist })

	got := g.selectNeighbors(cands, 2)
	ids := map[uint64]bool{}
	for _, slot := range got {
		ids[g.ids[slot]] = true
	}
	if len(got) != 2 || !ids[0] || !ids[3] {
		t.Fatalf("picked ids %v, want 0 (nearest in the cluster) and 3 (the outlier)", ids)
	}
}

func TestSearchWithNonPositiveTopKReturnsNothing(t *testing.T) {
	g := New(Config{Dim: 2, Metric: L2(), Seed: 1})
	for i := uint64(0); i < 10; i++ {
		if err := g.Insert(i, []float32{float32(i), 0}); err != nil {
			t.Fatal(err)
		}
	}
	for _, k := range []int{0, -1} {
		if res, err := g.Search([]float32{0, 0}, k, 10); err != nil || len(res) != 0 {
			t.Fatalf("Search topK=%d: %v, %v", k, res, err)
		}
		if res, err := g.ExactSearch([]float32{0, 0}, []uint64{1, 2}, k); err != nil || len(res) != 0 {
			t.Fatalf("ExactSearch topK=%d: %v, %v", k, res, err)
		}
	}
}

// TestVectorsSpanBlocks uses a dim large enough that a block holds only 32
// vectors, so vectors land in several blocks and every lookup crosses one.
func TestVectorsSpanBlocks(t *testing.T) {
	const dim = 1 << 16
	g := New(Config{Dim: dim, M: 4, EfConstruction: 16, Metric: L2(), Seed: 1})
	if per := 1 << g.blockShift; per != 32 {
		t.Fatalf("vectors per block = %d, want 32", per)
	}
	vecs := make([][]float32, 100)
	for i := range vecs {
		vecs[i] = make([]float32, dim)
		vecs[i][i] = 1
		vecs[i][dim-1] = float32(i)
	}
	for i, v := range vecs[:50] {
		if err := g.Insert(uint64(i), v); err != nil {
			t.Fatal(err)
		}
	}
	ids := make([]uint64, 50)
	for i := range ids {
		ids[i] = uint64(50 + i)
	}
	if err := g.InsertBatch(ids, vecs[50:]); err != nil {
		t.Fatal(err)
	}
	if len(g.data) != 4 {
		t.Fatalf("blocks = %d, want 4", len(g.data))
	}
	for i, v := range vecs {
		got, ok := g.Get(uint64(i))
		if !ok || got[i] != 1 || got[dim-1] != float32(i) {
			t.Fatalf("Get(%d) returned the wrong vector", i)
		}
		res, err := g.Search(v, 1, 32)
		if err != nil || len(res) != 1 || res[0].ID != uint64(i) {
			t.Fatalf("Search(vec %d) = %v, %v; want itself", i, res, err)
		}
	}
}
