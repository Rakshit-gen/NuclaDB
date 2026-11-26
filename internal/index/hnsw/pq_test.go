package hnsw

import (
	"math/rand"
	"testing"
)

// A PQ graph restored from its snapshot retrains its codes, and deleted
// and reinserted ids stay correct through both.
func TestPQDeleteReinsertAndRestore(t *testing.T) {
	const dim, n = 16, pqTrainAt + 500
	rng := rand.New(rand.NewSource(7))
	cfg := Config{Dim: dim, Metric: L2(), PQ: true}
	g := New(cfg)
	vecs := make([][]float32, n)
	for i := range vecs {
		vecs[i] = randomVector(rng, dim)
		if err := g.Insert(uint64(i), vecs[i]); err != nil {
			t.Fatal(err)
		}
	}
	if err := g.Delete(3); err != nil {
		t.Fatal(err)
	}
	moved := randomVector(rng, dim)
	if err := g.Insert(4, moved); err != nil {
		t.Fatal(err)
	}

	check := func(g *Graph, label string) {
		t.Helper()
		if res, _ := g.Search(vecs[3], 1, 50); len(res) == 1 && res[0].ID == 3 {
			t.Errorf("%s: deleted id 3 returned", label)
		}
		if res, _ := g.Search(moved, 1, 50); len(res) != 1 || res[0].ID != 4 || res[0].Distance != 0 {
			t.Errorf("%s: reinserted id 4 not found at its new vector: %v", label, res)
		}
		if g.Len() != n-1 {
			t.Errorf("%s: Len = %d, want %d", label, g.Len(), n-1)
		}
	}
	check(g, "live")

	nodes, entry, maxLevel, hasEntry := g.Snapshot()
	r := New(cfg)
	ids := make([]uint64, len(nodes))
	for i, nd := range nodes {
		ids[i] = nd.ID
	}
	if !r.BeginRestore(ids) {
		t.Fatal("BeginRestore")
	}
	for _, nd := range nodes {
		if !r.RestoreNode(nd) {
			t.Fatal("RestoreNode")
		}
	}
	if !r.EndRestore(entry, maxLevel, hasEntry) {
		t.Fatal("EndRestore")
	}
	if r.pq == nil {
		t.Fatal("restored graph did not train its codes")
	}
	check(r, "restored")
}
