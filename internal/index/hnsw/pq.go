package hnsw

import (
	"context"
	"math"
	"runtime"

	"github.com/Rakshit-gen/nucladb/internal/index/pq"
)

// PQ mode (Config.PQ) keeps the graph's vector storage, ids, tombstones and
// snapshot format, but builds no links. Once a graph holds pqTrainAt live
// vectors it trains a product-quantization codebook and an inverted file
// over them, and searches scan the codes in the lists nearest the query,
// then score the best candidates exactly against the stored vectors.
// Below pqTrainAt, a search scores every vector exactly.
const (
	pqTrainAt = 4096
	// pqMaxLists caps the inverted file. Each retrain encodes every live
	// vector, so retraining stops once the list count reaches the cap.
	pqMaxLists = 256
	// pqSample bounds how many vectors codebook and list training read.
	pqSample = 8192
)

type pqState struct {
	ivf       *pq.IVFIndex
	nlist     int
	trainedAt int // live vectors when trained; retrain at 4x
}

// pqSubvectors picks the code length: one byte per 8 dimensions, or the
// largest divisor of dim below that when 8 doesn't divide it.
func pqSubvectors(dim int) int {
	for m := max(1, dim/8); m > 1; m-- {
		if dim%m == 0 {
			return m
		}
	}
	return 1
}

// insertFlat is insertLocked for PQ mode. Caller holds wmu.
func (g *Graph) insertFlat(id uint64, vec []float32) {
	slot, existed := g.slots[id]
	if !existed {
		slot = uint32(len(g.nodes))
	}
	g.mu.Lock()
	if !existed || g.dead[slot] {
		g.live++
	}
	g.place(slot, &node{id: id, neighbors: make([][]uint32, 1)}, vec, existed)
	g.hasEntry = true
	g.entryPoint = slot
	st := g.pq
	g.mu.Unlock()

	if st != nil {
		_ = st.ivf.Insert(id, vec) // vec has the codebook's dimension
	}
	g.maybeTrainPQ()
}

// maybeTrainPQ trains the codes at pqTrainAt live vectors and retrains each
// time the graph grows 4x, until the list count hits pqMaxLists. Caller
// holds wmu.
func (g *Graph) maybeTrainPQ() {
	st := g.pq
	switch {
	case st == nil && g.live < pqTrainAt:
		return
	case st != nil && (st.nlist >= pqMaxLists || g.live < 4*st.trainedAt):
		return
	}
	g.trainPQ()
}

// trainPQ trains a codebook and inverted file on a sample of the live
// vectors and encodes all of them. Searches keep using the previous codes
// until the new ones are swapped in. Caller holds wmu.
//
// Known limit: writes wait for the whole train and encode, a few seconds
// at the last retrain; train off the write path if that pause matters.
func (g *Graph) trainPQ() {
	live := make([]uint32, 0, g.live)
	for slot := range g.nodes {
		if !g.dead[slot] {
			live = append(live, uint32(slot))
		}
	}
	step := max(1, len(live)/pqSample)
	sample := make([][]float32, 0, len(live)/step+1)
	for i := 0; i < len(live); i += step {
		sample = append(sample, g.vec(live[i]))
	}
	cb, err := pq.Train(pq.Config{Dim: g.cfg.Dim, NumSubvectors: pqSubvectors(g.cfg.Dim), KMeansIters: 10, Seed: 1}, sample)
	if err != nil {
		// Too few vectors for 256 centroids: keep scoring exactly.
		return
	}
	nlist := max(1, min(pqMaxLists, int(math.Sqrt(float64(len(live)))), len(sample)))
	ivf, err := pq.TrainIVF(cb, nlist, sample, 1)
	if err != nil {
		return
	}
	parallel(len(live), runtime.GOMAXPROCS(0), func(k int) {
		_ = ivf.Insert(g.nodes[live[k]].id, g.vec(live[k]))
	})
	runtime.KeepAlive(sample)

	g.mu.Lock()
	g.pq = &pqState{ivf: ivf, nlist: nlist, trainedAt: len(live)}
	g.mu.Unlock()
}

// searchPQ is SearchContext for PQ mode. ef sets how many lists are
// scanned and how many candidates are scored exactly: higher ef, better
// recall, slower search.
func (g *Graph) searchPQ(ctx context.Context, query []float32, topK, ef int) ([]SearchResult, error) {
	g.mu.RLock()
	st := g.pq
	g.mu.RUnlock()
	if st == nil {
		return g.ExactSearchContext(ctx, query, g.IDs(), topK)
	}
	q := query
	if g.unit {
		q = g.prep(query)
	}
	nprobe := min(st.nlist, max(1, ef/2))
	approx, err := st.ivf.Search(q, 4*ef, nprobe)
	if err != nil {
		return nil, err
	}
	ids := make([]uint64, len(approx))
	for i, r := range approx {
		ids[i] = r.ID
	}
	return g.ExactSearchContext(ctx, query, ids, topK)
}
