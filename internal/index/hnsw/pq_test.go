package hnsw

import (
	"math/rand"
	"testing"
)

// A PQ graph restored from its snapshot retrains its codes, and deleted
// and reinserted ids stay correct through both.
func TestPQDeleteReinsertAndRestore(t *testing.T) {
	t.Run("memory", func(t *testing.T) { testPQDeleteReinsertAndRestore(t, "") })
	t.Run("file", func(t *testing.T) { testPQDeleteReinsertAndRestore(t, t.TempDir()) })
}

func testPQDeleteReinsertAndRestore(t *testing.T, vectorDir string) {
	const dim, n = 16, pqTrainAt + 500
	rng := rand.New(rand.NewSource(7))
	cfg := Config{Dim: dim, Metric: L2(), PQ: true, VectorDir: vectorDir}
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
	r.pqTraining.Wait()
	if r.pq == nil {
		t.Fatal("restored graph did not train its codes")
	}
	check(r, "restored")
}

// A released file block keeps its contents and takes writes after.
func TestArenaFileRelease(t *testing.T) {
	a := new(arena)
	if err := a.useFile(t.TempDir()); err != nil {
		t.Fatal(err)
	}
	defer a.free()
	const n = 1 << 16
	b := a.fileFloat32s(n)
	if len(a.offset) != 1 {
		t.Fatal("block not file-backed")
	}
	b = b[:n]
	for i := range b {
		b[i] = float32(i)
	}
	a.release(b)
	b[7] = -1
	a.release(b)
	for i, v := range b {
		if want := float32(i); i != 7 && v != want || i == 7 && v != -1 {
			t.Fatalf("b[%d] = %v after release", i, v)
		}
	}
}

// Writes made while codes train in the background are in the codes once
// training is done: a moved vector is found at its new place, a deleted
// one is gone.
func TestPQWritesDuringTraining(t *testing.T) {
	const dim, n = 16, pqTrainAt
	rng := rand.New(rand.NewSource(3))
	g := New(Config{Dim: dim, Metric: L2(), PQ: true})
	vecs := make([][]float32, n+200)
	for i := range vecs {
		vecs[i] = randomVector(rng, dim)
	}
	for i := range n {
		if err := g.Insert(uint64(i), vecs[i]); err != nil {
			t.Fatal(err)
		}
	}
	// Training started at the last insert; write while it runs.
	for i := n; i < len(vecs); i++ {
		if err := g.Insert(uint64(i), vecs[i]); err != nil {
			t.Fatal(err)
		}
	}
	moved := randomVector(rng, dim)
	if err := g.Insert(10, moved); err != nil {
		t.Fatal(err)
	}
	if err := g.Delete(11); err != nil {
		t.Fatal(err)
	}
	g.pqTraining.Wait()
	if g.pq == nil {
		t.Fatal("not trained")
	}
	if got := g.pq.ivf.Len(); got != len(vecs)-1 {
		t.Fatalf("codes hold %d vectors, want %d", got, len(vecs)-1)
	}
	if res, _ := g.Search(moved, 1, 50); len(res) != 1 || res[0].ID != 10 {
		t.Fatalf("moved vector: %v", res)
	}
	if res, _ := g.Search(vecs[11], 1, 50); len(res) == 1 && res[0].ID == 11 {
		t.Fatal("deleted vector found")
	}
	if res, _ := g.Search(vecs[n+100], 1, 50); len(res) != 1 || res[0].ID != uint64(n+100) {
		t.Fatalf("vector written during training: %v", res)
	}
}
