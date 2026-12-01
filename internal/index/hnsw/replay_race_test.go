package hnsw

import (
	"math/rand"
	"runtime"
	"testing"
)

func randVecs(rng *rand.Rand, n, dim int) [][]float32 {
	out := make([][]float32, n)
	for i := range out {
		v := make([]float32, dim)
		for j := range v {
			v[j] = rng.Float32()
		}
		out[i] = v
	}
	return out
}

// upperInvariant fails if a node is listed as a neighbor at layer l but
// has no layer l itself, or if the entry point is below maxLevel. Either
// one let InsertBatch's parallel back-link step grow g.upper from several
// goroutines at once (fatal concurrent map write, seen on WAL replay).
func upperInvariant(t *testing.T, g *Graph) {
	t.Helper()
	g.mu.RLock()
	defer g.mu.RUnlock()
	if g.hasEntry && g.maxLevel > 0 && len(g.upper[g.entryPoint]) <= g.maxLevel {
		t.Fatalf("entry point %d has %d layers, maxLevel %d", g.entryPoint, len(g.upper[g.entryPoint]), g.maxLevel)
	}
	for slot, up := range g.upper {
		for l := 1; l < len(up); l++ {
			for _, nbr := range up[l] {
				if len(g.upper[nbr]) <= l {
					t.Fatalf("slot %d links to %d at layer %d, which only has %d layers", slot, nbr, l, len(g.upper[nbr]))
				}
			}
		}
	}
}

// Mixed writes (reinserts that land on fewer layers, deletes of every
// live node) followed by parallel batch inserts, as WAL replay does.
func TestInsertBatchAfterMixedWrites(t *testing.T) {
	for _, procs := range []int{1, 4, 8, 16} {
		prev := runtime.GOMAXPROCS(procs)
		for seed := int64(1); seed <= 6; seed++ {
			rng := rand.New(rand.NewSource(seed))
			const dim = 8
			g := New(Config{Dim: dim, M: 4, EfConstruction: 32, Metric: L2(), Seed: seed})
			base := randVecs(rng, 400, dim)
			for i, v := range base {
				if err := g.Insert(uint64(i), v); err != nil {
					t.Fatal(err)
				}
			}
			// Reinsert the high-level nodes many times so some land lower.
			for round := 0; round < 20; round++ {
				for slot, up := range g.upper {
					if len(up) > 1 {
						if err := g.Insert(g.ids[slot], randVecs(rng, 1, dim)[0]); err != nil {
							t.Fatal(err)
						}
					}
				}
			}
			// Tombstone everything, then add one node: it becomes the
			// entry point though it may sit below maxLevel.
			for i := range base {
				_ = g.Delete(uint64(i))
			}
			if err := g.Insert(10000, randVecs(rng, 1, dim)[0]); err != nil {
				t.Fatal(err)
			}
			upperInvariant(t, g)
			ids := make([]uint64, 2000)
			for i := range ids {
				ids[i] = uint64(20000 + i)
			}
			if err := g.InsertBatch(ids, randVecs(rng, len(ids), dim)); err != nil {
				t.Fatal(err)
			}
			upperInvariant(t, g)
			// Every new node must be reachable from the entry point.
			miss := 0
			for _, id := range ids[:200] {
				v, _ := g.Get(id)
				res, err := g.Search(v, 10, 200)
				if err != nil {
					t.Fatal(err)
				}
				hit := false
				for _, r := range res {
					hit = hit || r.ID == id
				}
				if !hit {
					miss++
				}
			}
			if miss > 4 {
				t.Fatalf("procs=%d seed=%d: %d of 200 inserted vectors not found", procs, seed, miss)
			}
		}
		runtime.GOMAXPROCS(prev)
	}
}

// A snapshot written before the fix can hold the broken shape: an entry
// point below maxLevel and upper-layer edges into nodes without that
// layer. Restoring one and batch-inserting on top must not race (run with
// -race) and must leave the entry point able to start a search.
func TestInsertBatchOnRestoredBrokenSnapshot(t *testing.T) {
	prev := runtime.GOMAXPROCS(8)
	defer runtime.GOMAXPROCS(prev)
	const dim = 8
	rng := rand.New(rand.NewSource(3))
	cfg := Config{Dim: dim, M: 4, EfConstruction: 32, Metric: L2(), Seed: 3}
	src := New(cfg)
	for i, v := range randVecs(rng, 600, dim) {
		if err := src.Insert(uint64(i), v); err != nil {
			t.Fatal(err)
		}
	}
	nodes, entry, maxLevel, has := src.Snapshot()
	// Break it: drop the upper layers of the entry point and of every node
	// some layer-1 list points to, keeping the edges into them.
	pointed := map[uint64]bool{}
	for _, ns := range nodes {
		if len(ns.Neighbors) > 1 {
			for _, id := range ns.Neighbors[1] {
				pointed[id] = true
			}
		}
	}
	for i, ns := range nodes {
		if ns.ID == entry || pointed[ns.ID] {
			nodes[i].Level, nodes[i].Neighbors = 0, ns.Neighbors[:1]
		}
	}
	g := New(cfg)
	ids := make([]uint64, len(nodes))
	for i, ns := range nodes {
		ids[i] = ns.ID
	}
	if !g.BeginRestore(ids) {
		t.Fatal("BeginRestore")
	}
	for _, ns := range nodes {
		if !g.RestoreNode(ns) {
			t.Fatal("RestoreNode")
		}
	}
	if !g.EndRestore(entry, maxLevel, has) {
		t.Fatal("EndRestore")
	}
	newIDs := make([]uint64, 3000)
	for i := range newIDs {
		newIDs[i] = uint64(10000 + i)
	}
	if err := g.InsertBatch(newIDs, randVecs(rng, len(newIDs), dim)); err != nil {
		t.Fatal(err)
	}
	if len(g.upper[g.entryPoint]) <= g.maxLevel {
		t.Fatalf("entry point has %d layers, maxLevel %d", len(g.upper[g.entryPoint]), g.maxLevel)
	}
	v, _ := g.Get(newIDs[0])
	if res, err := g.Search(v, 10, 200); err != nil || len(res) == 0 {
		t.Fatalf("search after restore: %v %v", res, err)
	}
}
