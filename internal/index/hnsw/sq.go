package hnsw

import (
	"context"
	"math"
	"sort"
	"sync"
)

// SQ mode (Config.SQ) builds the same graph as plain HNSW, but searches
// walk it on 8-bit codes, one byte per dimension, and only the best few
// candidates are scored against the full vectors. Codes are a quarter of
// the size of the vectors, so the walk reads a quarter of the memory; the best few candidates it ends
// with are then scored against the full vectors, and
// with Config.VectorDir the full vectors live in a file the OS can page
// out. One scale for all dimensions keeps the distance a plain sum of
// squared byte differences, which the CPU does 16 bytes at a time.

// sqTrainAt is how many vectors are seen before the scale is fixed and
// codes start; until then searches score full vectors.
const sqTrainAt = 1024

// sqRecheck is how many candidates per result are rescored against full
// vectors. Rescoring all ef of them gave SIFT-small the same recall, but
// each rescore reads a vector from the file (see readVec).
const sqRecheck = 3

type sqState struct {
	lo, inv float64 // code = round((x - lo) * inv), clipped to 0..255
}

// trainSQ fixes the scale from the smallest and largest value in the
// stored vectors. Clipping the 0.1% tails instead, as Qdrant does by
// default, cost SIFT recall: its large values are rare but decide many
// distances. Later values outside the range clip, and the exact rescore
// covers the rest. Then it encodes the first n slots, every vector stored
// so far. Caller holds mu.
func (g *Graph) trainSQ(n int) {
	lo, hi := float64(math.MaxFloat32), -float64(math.MaxFloat32)
	for s := range n {
		for _, x := range g.vec(uint32(s)) {
			lo, hi = min(lo, float64(x)), max(hi, float64(x))
		}
	}
	width := hi - lo
	if width == 0 {
		width = 1
	}
	g.sq = &sqState{lo: lo, inv: 255 / width}
	for s := range n {
		g.encode(g.vec(uint32(s)), g.code(uint32(s)))
	}
}

func (g *Graph) encode(v []float32, dst []byte) {
	st := g.sq
	for i, x := range v {
		c := math.Round((float64(x) - st.lo) * st.inv)
		dst[i] = byte(min(max(c, 0), 255))
	}
}

// code returns slot's code. It aliases g.codes.
func (g *Graph) code(slot uint32) []byte {
	b := g.codes[slot>>g.blockShift]
	i := int(slot&(1<<g.blockShift-1)) * g.cfg.Dim
	return b[i : i+g.cfg.Dim : i+g.cfg.Dim]
}

// searchSQ is SearchContext for a trained SQ graph. Caller holds mu.RLock.
func (g *Graph) searchSQ(ctx context.Context, query []float32, topK, ef int, accept func(uint64) bool) ([]SearchResult, error) {
	q := make([]byte, g.cfg.Dim)
	g.encode(query, q)

	entry := g.entryPoint
	best := l2u8(q, g.code(entry))
	for l := g.maxLevel; l > 0; l-- {
		if err := ctx.Err(); err != nil {
			return nil, err
		}
		for improved := true; improved; {
			improved = false
			for _, nb := range g.links(entry, l) {
				if d := l2u8(q, g.code(nb)); d < best {
					best, entry, improved = d, nb, true
				}
			}
		}
	}

	visited := g.getVisited()
	defer g.putVisited(visited)
	visited.reset(len(g.ids))
	visited.visit(entry)
	frontier, results := &visited.frontier, &visited.results
	*frontier, *results = (*frontier)[:0], (*results)[:0]
	frontier.push(candidate{id: entry, dist: float32(best)})
	if g.keep(entry, accept) {
		results.push(candidate{id: entry, dist: float32(best)})
	}
	for steps := 0; frontier.Len() > 0; steps++ {
		if steps&63 == 0 {
			if err := ctx.Err(); err != nil {
				return nil, err
			}
		}
		c := frontier.pop()
		if results.Len() >= ef && c.dist > (*results)[0].dist {
			break
		}
		// Read every unvisited neighbor's code before scoring any, so the
		// cache misses overlap; see searchLayerContext.
		fresh := visited.fresh[:0]
		var touch byte
		for _, nb := range g.links(c.id, 0) {
			if !visited.visit(nb) {
				fresh = append(fresh, nb)
				code := g.code(nb)
				for i := 0; i < len(code); i += 128 {
					touch += code[i]
				}
			}
		}
		visited.fresh = fresh
		visited.sink += float32(touch)
		for _, nb := range fresh {
			d := float32(l2u8(q, g.code(nb)))
			if results.Len() < ef || d < (*results)[0].dist {
				frontier.push(candidate{id: nb, dist: d})
				if g.keep(nb, accept) {
					if results.Len() < ef {
						results.push(candidate{id: nb, dist: d})
					} else {
						results.replaceTop(candidate{id: nb, dist: d})
					}
				}
			}
		}
	}

	// Rescore the best few exactly: codes misorder close calls. The
	// results heap pops farthest first.
	cands := make([]candidate, results.Len())
	for i := len(cands) - 1; i >= 0; i-- {
		cands[i] = results.pop()
	}
	cands = cands[:min(len(cands), sqRecheck*topK)]
	g.rescore(query, cands)
	sort.Slice(cands, func(i, j int) bool { return cands[i].dist < cands[j].dist })
	cands = cands[:min(len(cands), topK)]
	out := make([]SearchResult, len(cands))
	for i, c := range cands {
		out[i] = SearchResult{ID: g.ids[c.id], Distance: c.dist}
	}
	return out, nil
}

// sqReaders is how many goroutines rescore a search's candidates when the
// vectors are read from the file. Reads that miss the OS's file cache go
// to the disk, and an SSD answers several at once about as fast as one.
const sqReaders = 6

// rescore sets each candidate's exact distance.
func (g *Graph) rescore(query []float32, cands []candidate) {
	if g.mem.file == nil || len(cands) < 2*sqReaders {
		buf := make([]float32, g.cfg.Dim)
		for i := range cands {
			cands[i].dist = g.scoreVec(query, g.readVec(cands[i].id, buf))
		}
		return
	}
	var wg sync.WaitGroup
	per := (len(cands) + sqReaders - 1) / sqReaders
	for start := 0; start < len(cands); start += per {
		part := cands[start:min(start+per, len(cands))]
		wg.Add(1)
		go func() {
			defer wg.Done()
			buf := make([]float32, g.cfg.Dim)
			for i := range part {
				part[i].dist = g.scoreVec(query, g.readVec(part[i].id, buf))
			}
		}()
	}
	wg.Wait()
}
