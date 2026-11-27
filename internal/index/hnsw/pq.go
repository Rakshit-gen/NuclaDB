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
	if g.pqPending != nil {
		g.pqPending[id] = struct{}{}
	}
	g.hasEntry = true
	g.entryPoint = slot
	st := g.pq
	g.mu.Unlock()

	if st != nil {
		_ = st.ivf.Insert(id, vec) // vec has the codebook's dimension
	}
	g.maybeTrainPQ()
}

// maybeTrainPQ starts training the codes at pqTrainAt live vectors and
// again each time the graph grows 4x, until the list count hits
// pqMaxLists. Training runs in the background; searches use the previous
// codes, or score exactly, until it's done. Caller holds wmu.
func (g *Graph) maybeTrainPQ() {
	st := g.pq
	switch {
	case g.pqPending != nil: // already training
		return
	case st == nil && g.live < pqTrainAt:
		return
	case st != nil && (st.nlist >= pqMaxLists || g.live < 4*st.trainedAt):
		return
	}
	g.mu.Lock()
	g.pqPending = map[uint64]struct{}{}
	g.mu.Unlock()
	g.pqTraining.Add(1)
	go func() {
		defer g.pqTraining.Done()
		g.trainPQ()
	}()
}

// trainPQ trains a codebook and inverted file on a sample of the live
// vectors, encodes all of them, and swaps the result in. Writes carry on
// meanwhile: each id written while it runs is noted in pqPending and
// encoded again just before the swap, the only part that holds writers.
func (g *Graph) trainPQ() {
	g.mu.RLock()
	live := make([]uint32, 0, g.live)
	for slot := range g.nodes {
		if !g.dead[slot] {
			live = append(live, uint32(slot))
		}
	}
	step := max(1, len(live)/pqSample)
	sample := make([][]float32, 0, len(live)/step+1)
	for i := 0; i < len(live); i += step {
		sample = append(sample, append([]float32(nil), g.vec(live[i])...))
	}
	g.mu.RUnlock()

	ivf, nlist, err := trainIVF(g.cfg.Dim, len(live), sample)
	if err != nil {
		// Too few distinct vectors for the codebook: keep scoring exactly.
		g.mu.Lock()
		g.pqPending = nil
		g.mu.Unlock()
		return
	}
	const chunk = 1024
	parallel((len(live)+chunk-1)/chunk, runtime.GOMAXPROCS(0), func(c int) {
		g.mu.RLock()
		defer g.mu.RUnlock()
		for _, slot := range live[c*chunk : min(len(live), (c+1)*chunk)] {
			if !g.dead[slot] {
				_ = ivf.Insert(g.nodes[slot].id, g.vec(slot))
			}
		}
	})

	g.wmu.Lock()
	defer g.wmu.Unlock()
	for id := range g.pqPending {
		if slot, ok := g.slots[id]; ok && !g.dead[slot] {
			_ = ivf.Insert(id, g.vec(slot))
		} else {
			ivf.Delete(id)
		}
	}
	g.mu.Lock()
	g.pq = &pqState{ivf: ivf, nlist: nlist, trainedAt: len(live)}
	g.pqPending = nil
	g.mu.Unlock()
	g.releaseVectors()
}

func trainIVF(dim, live int, sample [][]float32) (*pq.IVFIndex, int, error) {
	cb, err := pq.Train(pq.Config{Dim: dim, NumSubvectors: pqSubvectors(dim), KMeansIters: 10, Seed: 1}, sample)
	if err != nil {
		return nil, 0, err
	}
	nlist := max(1, min(pqMaxLists, int(math.Sqrt(float64(live))), len(sample)))
	ivf, err := pq.TrainIVF(cb, nlist, sample, 1)
	return ivf, nlist, err
}

// releaseVectors drops file-backed vectors from memory after a pass that
// read them all. Caller holds wmu, so no write lands between a block's
// write-back and its remap.
func (g *Graph) releaseVectors() {
	for _, b := range g.data {
		g.mem.release(b)
	}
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
