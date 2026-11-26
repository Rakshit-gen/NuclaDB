package pq

import (
	"container/heap"
	"errors"
	"math/rand"
	"sort"
	"sync"
)

// ErrBadNList is returned by TrainIVF when nlist is below 1 or above the
// number of training vectors.
var ErrBadNList = errors.New("pq: nlist must be between 1 and the number of training vectors")

// IVFIndex is Index with an inverted file in front of it: vectors are
// split into nlist lists by their nearest coarse centroid, and a search
// only scans the nprobe lists closest to the query instead of every code.
// Scan cost drops to roughly nprobe/nlist of the flat Index, at some recall
// cost when a true neighbor sits in a list that wasn't probed.
//
// Codes are PQ codes of the raw vector, from the same Codebook a flat Index
// uses. Encoding the residual (vector minus its list centroid) usually buys
// more recall per byte; it needs a codebook trained on residuals.
type IVFIndex struct {
	codebook  *Codebook
	dim       int
	nlist     int
	centroids []float32 // nlist x dim

	mu     sync.RWMutex
	lists  []ivfList
	listOf map[uint64]listPos
}

// ivfList stores a list's entries back to back so a search reads it in
// one pass: entry i is ids[i], with its code at codes[i*m:(i+1)*m].
type ivfList struct {
	ids   []uint64
	codes []byte
}

type listPos struct{ list, pos int }

// remove swaps the last entry into pos and drops the last slot, keeping
// listOf current for the entry that moved. Caller holds mu.
func (idx *IVFIndex) remove(at listPos) {
	l := &idx.lists[at.list]
	m := idx.codebook.NumSubvectors()
	last := len(l.ids) - 1
	if at.pos != last {
		moved := l.ids[last]
		l.ids[at.pos] = moved
		copy(l.codes[at.pos*m:(at.pos+1)*m], l.codes[last*m:])
		idx.listOf[moved] = at
	}
	l.ids = l.ids[:last]
	l.codes = l.codes[:last*m]
}

// TrainIVF fits nlist coarse centroids to sample with k-means and returns
// an empty IVFIndex that encodes vectors with codebook.
func TrainIVF(codebook *Codebook, nlist int, sample [][]float32, seed int64) (*IVFIndex, error) {
	if nlist < 1 || nlist > len(sample) {
		return nil, ErrBadNList
	}
	for _, v := range sample {
		if len(v) != codebook.Dim() {
			return nil, ErrDimMismatch
		}
	}
	lists := make([]ivfList, nlist)
	return &IVFIndex{
		codebook:  codebook,
		dim:       codebook.Dim(),
		nlist:     nlist,
		centroids: kmeans(sample, nlist, 25, rand.New(rand.NewSource(seed))),
		lists:     lists,
		listOf:    make(map[uint64]listPos),
	}, nil
}

// nearestLists returns the n list numbers whose centroids are closest to v.
func (idx *IVFIndex) nearestLists(v []float32, n int) []int {
	if n <= 0 {
		return nil
	}
	if n == 1 {
		// Insert's case: a linear scan, not a sort of every list.
		best, bestDist := 0, sqDist(v, centroidAt(idx.centroids, 0, idx.dim))
		for c := 1; c < idx.nlist; c++ {
			if d := sqDist(v, centroidAt(idx.centroids, c, idx.dim)); d < bestDist {
				best, bestDist = c, d
			}
		}
		return []int{best}
	}
	order := make([]int, idx.nlist)
	dists := make([]float32, idx.nlist)
	for c := range order {
		order[c] = c
		dists[c] = sqDist(v, centroidAt(idx.centroids, c, idx.dim))
	}
	sort.Slice(order, func(i, j int) bool { return dists[order[i]] < dists[order[j]] })
	if n > len(order) {
		n = len(order)
	}
	return order[:n]
}

// Insert encodes vector, files it under its nearest list, and replaces any
// existing entry for id.
func (idx *IVFIndex) Insert(id uint64, vector []float32) error {
	code, err := idx.codebook.Encode(vector)
	if err != nil {
		return err
	}
	list := idx.nearestLists(vector, 1)[0]

	idx.mu.Lock()
	defer idx.mu.Unlock()
	if old, ok := idx.listOf[id]; ok {
		idx.remove(old)
	}
	l := &idx.lists[list]
	idx.listOf[id] = listPos{list: list, pos: len(l.ids)}
	l.ids = append(l.ids, id)
	l.codes = append(l.codes, code...)
	return nil
}

// Delete removes id. Deleting an absent id is a no-op.
func (idx *IVFIndex) Delete(id uint64) {
	idx.mu.Lock()
	defer idx.mu.Unlock()
	if at, ok := idx.listOf[id]; ok {
		idx.remove(at)
		delete(idx.listOf, id)
	}
}

// Len returns the number of stored codes.
func (idx *IVFIndex) Len() int {
	idx.mu.RLock()
	defer idx.mu.RUnlock()
	return len(idx.listOf)
}

// Search returns the topK codes with the smallest ADC distance to query,
// scanning only the nprobe lists nearest to it. nprobe >= nlist scans
// everything and matches the flat Index.
func (idx *IVFIndex) Search(query []float32, topK, nprobe int) ([]SearchResult, error) {
	if topK <= 0 || nprobe <= 0 {
		return nil, nil
	}
	table, err := idx.codebook.NewDistanceTable(query)
	if err != nil {
		return nil, err
	}
	probe := idx.nearestLists(query, nprobe)

	idx.mu.RLock()
	defer idx.mu.RUnlock()

	h := &maxHeap{}
	for _, list := range probe {
		l := idx.lists[list]
		m := idx.codebook.NumSubvectors()
		for i, id := range l.ids {
			d := table.Distance(l.codes[i*m : (i+1)*m])
			if h.Len() < topK {
				heap.Push(h, scored{id: id, dist: d})
			} else if d < (*h)[0].dist {
				(*h)[0] = scored{id: id, dist: d}
				heap.Fix(h, 0)
			}
		}
	}

	out := make([]SearchResult, h.Len())
	for i := len(out) - 1; i >= 0; i-- {
		s := heap.Pop(h).(scored)
		out[i] = SearchResult{ID: s.id, Distance: s.dist}
	}
	return out, nil
}

// SearchRerank is Search followed by the same exact re-ranking stage as
// Index.SearchRerank.
func (idx *IVFIndex) SearchRerank(query []float32, topK, nprobe, candidates int, vectorOf func(id uint64) ([]float32, bool)) ([]SearchResult, error) {
	if candidates < topK {
		candidates = topK
	}
	approx, err := idx.Search(query, candidates, nprobe)
	if err != nil {
		return nil, err
	}
	return rerank(query, topK, approx, vectorOf), nil
}
