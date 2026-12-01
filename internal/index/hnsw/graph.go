// Package hnsw implements a Hierarchical Navigable Small World graph for
// approximate nearest-neighbor search over dense vectors, following Malkov &
// Yashunin, "Efficient and robust approximate nearest neighbor search using
// Hierarchical Navigable Small World graphs" (2016/2018).
package hnsw

import (
	"context"
	"errors"
	"fmt"
	"math"
	"math/bits"
	"math/rand"
	"runtime"
	"slices"
	"sort"
	"sync"
	"time"
	"unsafe"
)

// ErrDimensionMismatch is returned when a vector's length does not match
// the graph's configured dimensionality.
var ErrDimensionMismatch = errors.New("hnsw: vector dimension mismatch")

// ErrNonFiniteVector is returned for NaN or infinite components, which do
// not define a stable distance ordering and would poison graph traversal.
var ErrNonFiniteVector = errors.New("hnsw: vector contains NaN or infinity")

// ErrNotFound is returned when an operation references an id that does not
// exist in the graph.
var ErrNotFound = errors.New("hnsw: id not found")

// Config controls the graph's build/search quality-vs-cost tradeoffs.
type Config struct {
	// Dim is the fixed dimensionality of every vector stored in the graph.
	Dim int
	// M is the number of bidirectional links created per node at layers
	// above 0. Higher M improves recall at the cost of memory and build
	// time. 16 is a reasonable default per the original paper.
	M int
	// EfConstruction controls the candidate list size used while building
	// the graph. Higher values improve recall at the cost of insert speed.
	EfConstruction int
	// Metric is the distance function used to rank neighbors.
	Metric Metric
	// Seed makes level assignment deterministic for tests; 0 uses a
	// time-seeded source.
	Seed int64
	// PQ builds no graph links. Search scans product-quantized codes
	// instead and scores the best candidates exactly (see pq.go), so
	// inserts are cheap and recall depends on ef. Only l2 and cosine
	// rank correctly this way.
	PQ bool
	// SQ builds a normal graph but searches it on 8-bit codes and scores
	// only the best few candidates exactly (see sq.go). Only l2 and cosine
	// rank correctly this way.
	SQ bool
	// VectorDir, in PQ or SQ mode, keeps full vectors in a scratch file in
	// this directory instead of memory. A search reads only the vectors it
	// rescores, so the OS pages the rest out. In SQ mode searches read
	// those with pread, and codes and layer-0 links go in the file too:
	// they stay in memory, but are written back once writes pause, so the
	// OS can drop them under pressure. Empty keeps everything in memory.
	VectorDir string
}

func (c Config) withDefaults() Config {
	if c.M <= 1 {
		c.M = 16
	}
	if c.EfConstruction <= 0 {
		c.EfConstruction = 200
	}
	if c.Metric == nil {
		c.Metric = Cosine()
	}
	return c
}

func validateVector(v []float32, dim int) error {
	if len(v) != dim {
		return fmt.Errorf("%w: want %d numbers, got %d", ErrDimensionMismatch, dim, len(v))
	}
	for _, x := range v {
		if math.IsNaN(float64(x)) || math.IsInf(float64(x), 0) {
			return ErrNonFiniteVector
		}
	}
	return nil
}

// node stages a new node while it is inserted; place stores it into the
// graph's flat arrays and the node itself is dropped.
type node struct {
	id    uint64
	level int
	// neighbors[l] = neighbor slots at layer l. place copies layer 0 into
	// Graph.links0 and keeps the rest in Graph.upper.
	neighbors [][]uint32
}

// Graph is a concurrency-safe HNSW index.
//
// Writers (Insert, Delete, Restore) run one at a time under wmu. Since only
// writers change the graph, a writer holding wmu can read it with no other
// lock, so Insert does its neighbor search (almost all of its cost) without
// touching mu, and takes mu's write lock only to link the new node in.
// Searches hold mu's read lock, so they wait for that short linking step
// but not for the search that precedes it.
type Graph struct {
	cfg Config

	wmu sync.Mutex // serializes writers; also guards rng
	mu  sync.RWMutex
	// ids is indexed by slot, a dense internal number each id keeps for
	// the graph's lifetime (a reinsert reuses it). Edges store slots, so
	// traversal indexes a slice instead of hashing into a map, and the
	// visited set can be a flat array (see visitedSet).
	ids []uint64
	// upper holds the links above layer 0 of the nodes that have any
	// (about 1 in M): upper[slot][l] for l >= 1, with [0] unused. A struct
	// per node cost about 80 bytes each at 1M vectors. Readers only read
	// the map; entries are added or removed under mu's write lock or, for
	// a node not yet searchable, under wmu with no searches running on it.
	upper map[uint32][][]uint32
	// data holds every slot's vector back to back, in blocks of
	// 1<<blockShift vectors (about 8 MB each), and dead marks tombstoned
	// slots. Kept out of node so the search loop scores a neighbor with a
	// read into a flat array instead of following a pointer to its node and
	// another to its vector. Blocks, rather than one slice, because a full
	// block is never copied again: growing one 512 MB slice by append
	// copied it over and over under the write lock and left the old copies
	// for the GC, which took a 1M-vector server from 1.7 to 2.8 GB RSS.
	data       [][]float32
	blockShift uint
	// dataOff[b] is where data[b] starts in the vector file, or -1 for a
	// block in memory. readVec reads from there.
	dataOff []int64
	// idleRelease drops file-backed vectors from memory once writes stop
	// for a moment; see appendVec.
	idleRelease *time.Timer
	dead        []bool
	// links0 holds every slot's layer-0 links in blocks of the same slot
	// count as data: per slot, a count and then 2M slots. Layer 0 is where
	// a search spends nearly all its time, and reading a neighbor list
	// straight from here is one memory access instead of three pointer
	// hops (node, then its [][]uint32, then the list).
	links0     [][]uint32
	linkStride int
	// codes holds SQ mode's 8-bit codes, in blocks matching data; sq is
	// nil until the scale is trained.
	codes [][]byte
	sq    *sqState
	// sqReleased is the slot count when SQ mode last dropped the full
	// vectors from memory; see appendVec.
	sqReleased int
	mem        *arena            // backs data and links0
	slots      map[uint64]uint32 // id -> slot
	entryPoint uint32
	hasEntry   bool
	maxLevel   int
	live       int // non-deleted nodes, kept current so Len is O(1)
	levelMult  float64
	rng        *rand.Rand

	// unit is set for cosine: vectors and queries are scaled to length 1
	// on the way in, so dist can be a plain dot product instead of
	// recomputing both norms on every comparison.
	unit bool
	dist func(a, b []float32) float32
	// kind lets the search loop call the built-in metrics directly; a call
	// through dist can't be inlined and costs on every distance.
	kind metricKind

	visitedFree chan *visitedSet

	restoreMark  []uint32 // only during a restore; see RestoreNode
	restoreStamp uint32

	pq *pqState // PQ mode only, nil until trained; swapped under mu
	// pqPending, while codes train in the background, collects the ids
	// written since training started (see trainPQ). Written under mu.
	pqPending  map[uint64]struct{}
	pqTraining sync.WaitGroup
}

// New creates an empty graph with the given configuration.
func New(cfg Config) *Graph {
	cfg = cfg.withDefaults()
	src := rand.NewSource(cfg.Seed)
	if cfg.Seed == 0 {
		src = rand.NewSource(rand.Int63())
	}
	g := &Graph{
		cfg:       cfg,
		slots:     make(map[uint64]uint32),
		upper:     make(map[uint32][][]uint32),
		levelMult: 1 / math.Log(float64(cfg.M)),
		rng:       rand.New(src),
		dist:      cfg.Metric.Distance,

		visitedFree: make(chan *visitedSet, 4*runtime.GOMAXPROCS(0)),
		// The largest power-of-two vector count that fits in 8 MB.
		blockShift: uint(bits.Len(uint(max(8<<20/(4*max(cfg.Dim, 1)), 1))) - 1),
		linkStride: 1 + 2*cfg.M,
		mem:        new(arena),
	}
	if cfg.PQ {
		g.linkStride = 1 // a zero link count per slot
	}
	if cfg.PQ || cfg.SQ {
		if cfg.VectorDir != "" {
			// Known limit: without a usable directory the vectors stay in
			// memory; the graph works the same, only larger.
			_ = g.mem.useFile(cfg.VectorDir)
		}
	}
	runtime.AddCleanup(g, (*arena).free, g.mem)
	switch cfg.Metric.(type) {
	case l2Metric:
		g.kind = kindL2
	case cosineMetric:
		g.unit, g.dist, g.kind = true, unitCosine, kindUnit
	case dotMetric:
		g.kind = kindDot
	}
	return g
}

type metricKind uint8

const (
	kindOther metricKind = iota
	kindL2
	kindUnit // cosine on unit vectors: 1 - dot
	kindDot
)

// score is g.dist(q, g.vec(slot)) without the indirect call for the
// built-in metrics.
func (g *Graph) score(q []float32, slot uint32) float32 {
	return g.scoreVec(q, g.vec(slot))
}

// scoreVec is score against a vector already in hand.
func (g *Graph) scoreVec(q, v []float32) float32 {
	switch g.kind {
	case kindL2:
		return l2(q, v)
	case kindUnit:
		return 1 - dot(q, v)
	case kindDot:
		return -dot(q, v)
	}
	return g.dist(q, v)
}

// prep returns the graph's own copy of v, scaled to unit length for cosine.
func (g *Graph) prep(v []float32) []float32 {
	v = append([]float32(nil), v...)
	if g.unit {
		normalize(v)
	}
	return v
}

// vec returns slot's stored vector. It aliases g.data, so callers must not
// keep it past a write that could grow the graph.
func (g *Graph) vec(slot uint32) []float32 {
	b := g.data[slot>>g.blockShift]
	i := int(slot&(1<<g.blockShift-1)) * g.cfg.Dim
	return b[i : i+g.cfg.Dim : i+g.cfg.Dim]
}

// readVec returns slot's vector like vec, but reads a file-backed one into
// buf with pread instead of through the mapping, so it doesn't bring the
// file's pages back into the process. For the few vectors a search
// rescores, that costs about a microsecond each and keeps the full
// vectors out of memory for good.
func (g *Graph) readVec(slot uint32, buf []float32) []float32 {
	bi := slot >> g.blockShift
	off := g.dataOff[bi]
	if off < 0 {
		return g.vec(slot)
	}
	b := unsafe.Slice((*byte)(unsafe.Pointer(unsafe.SliceData(buf))), 4*len(buf))
	off += int64(slot&(1<<g.blockShift-1)) * int64(4*g.cfg.Dim)
	if _, err := g.mem.file.ReadAt(b, off); err != nil {
		return g.vec(slot)
	}
	return buf
}

// appendVec stores the vector for the next new slot, len(g.ids) before
// that node is appended, and an empty layer-0 link list for it. Each block
// is allocated whole from g.mem; untouched pages of a mostly empty block
// take no memory.
func (g *Graph) appendVec(vec []float32) {
	bi := len(g.ids) >> g.blockShift
	if bi == len(g.data) {
		per := 1 << g.blockShift
		if bi > 0 {
			g.mem.release(g.data[bi-1]) // full now; only searches read it again
		}
		g.data = append(g.data, g.mem.fileFloat32s(per*g.cfg.Dim))
		off, ok := g.mem.fileOffset(g.data[bi])
		if !ok {
			off = -1
		}
		g.dataOff = append(g.dataOff, off)
		if g.cfg.SQ {
			// In the file too, so an idle flush leaves them clean.
			g.links0 = append(g.links0, g.mem.fileUint32s(per*g.linkStride))
			g.codes = append(g.codes, g.mem.fileBytes(per*g.cfg.Dim))
		} else {
			g.links0 = append(g.links0, g.mem.uint32s(per*g.linkStride))
		}
	}
	g.data[bi] = append(g.data[bi], vec...) // within capacity, never copies
	g.links0[bi] = g.links0[bi][:len(g.links0[bi])+g.linkStride]
	if g.cfg.SQ {
		slot := uint32(len(g.ids))
		switch {
		case g.sq != nil:
			g.encode(vec, g.code(slot))
		case slot+1 == sqTrainAt:
			g.trainSQ(sqTrainAt)
		}
		// Inserts read neighbors' full vectors, which pulls file pages
		// back into memory; drop them now and then so a bulk load doesn't
		// end with every vector resident. Writers hold wmu here.
		if g.mem.file != nil {
			if int(slot)-g.sqReleased >= 1<<16 {
				g.releaseVectors()
				g.sqReleased = int(slot)
			}
			// And once writes stop, so the end of a load doesn't stay
			// resident until the next one.
			if g.idleRelease == nil {
				g.idleRelease = time.AfterFunc(2*time.Second, func() {
					g.wmu.Lock()
					g.releaseVectors()
					g.mem.flush() // links and codes stay mapped, now clean
					g.wmu.Unlock()
				})
			} else {
				g.idleRelease.Reset(2 * time.Second)
			}
		}
	}
}

// links returns slot's neighbors at layer l (nil if slot doesn't reach l).
// A layer-0 list aliases g.links0, with room to append up to 2M entries in
// place; either way, store a changed list with setLinks.
func (g *Graph) links(slot uint32, l int) []uint32 {
	if l == 0 {
		b := g.links0[slot>>g.blockShift]
		i := int(slot&(1<<g.blockShift-1)) * g.linkStride
		return b[i+1 : i+1+int(b[i]) : i+g.linkStride]
	}
	up := g.upper[slot]
	if l >= len(up) {
		return nil
	}
	return up[l]
}

// setLinks stores ids as slot's neighbors at layer l. At layer 0, ids must
// hold at most 2M entries. Caller holds mu, or wmu before slot is placed.
func (g *Graph) setLinks(slot uint32, l int, ids []uint32) {
	if l == 0 {
		b := g.links0[slot>>g.blockShift]
		i := int(slot&(1<<g.blockShift-1)) * g.linkStride
		b[i] = uint32(copy(b[i+1:i+g.linkStride], ids))
		return
	}
	g.growUpper(slot, l) // a no-op in InsertBatch's parallel step; see insertChunk
	g.upper[slot][l] = ids
}

// Config returns the graph's configuration with defaults filled in.
func (g *Graph) Config() Config { return g.cfg }

// Len returns the number of live (non-deleted) vectors in the graph.
func (g *Graph) Len() int {
	g.mu.RLock()
	defer g.mu.RUnlock()
	return g.live
}

// Tombstones returns how many deleted nodes are still in the graph. Deletes
// only mark a node, so it keeps its memory and still gets walked through
// by searches until Compact drops it.
func (g *Graph) Tombstones() int {
	g.mu.RLock()
	defer g.mu.RUnlock()
	return len(g.ids) - g.live
}

// Compact returns a new graph holding only g's live vectors. g itself is
// left as it was. The caller must stop writes to g until it has swapped
// in the result, or they won't be in it.
func (g *Graph) Compact() (*Graph, error) {
	g.wmu.Lock()
	var ids []uint64
	var vecs [][]float32
	for slot, id := range g.ids {
		if !g.dead[slot] {
			ids = append(ids, id)
			vecs = append(vecs, g.vec(uint32(slot)))
		}
	}
	g.wmu.Unlock()

	ng := New(g.cfg)
	err := ng.InsertBatch(ids, vecs)
	runtime.KeepAlive(g) // vecs point into g's blocks, which g's cleanup unmaps
	return ng, err
}

// Get returns a copy of id's stored vector. Cosine graphs store vectors at
// unit length, so that is what comes back for them.
func (g *Graph) Get(id uint64) ([]float32, bool) {
	g.mu.RLock()
	defer g.mu.RUnlock()
	slot, ok := g.slots[id]
	if !ok || g.dead[slot] {
		return nil, false
	}
	return append([]float32(nil), g.vec(slot)...), true
}

// IDs returns every live id, in no particular order.
func (g *Graph) IDs() []uint64 {
	g.mu.RLock()
	defer g.mu.RUnlock()
	out := make([]uint64, 0, g.live)
	for slot, id := range g.ids {
		if !g.dead[slot] {
			out = append(out, id)
		}
	}
	return out
}

// CountNew returns how many distinct ids in ids are not live in the graph,
// i.e. how much Len would grow if they were all inserted now.
func (g *Graph) CountNew(ids []uint64) int {
	seen := make(map[uint64]struct{}, len(ids))
	g.mu.RLock()
	defer g.mu.RUnlock()
	for _, id := range ids {
		if slot, ok := g.slots[id]; ok && !g.dead[slot] {
			continue
		}
		seen[id] = struct{}{}
	}
	return len(seen)
}

func (g *Graph) randomLevel() int {
	// Standard HNSW level assignment: P(level >= l) decays exponentially so
	// higher layers stay sparse, giving log-time greedy descent.
	level := int(math.Floor(-math.Log(g.rng.Float64()) * g.levelMult))
	return min(level, 64)
}

// Insert adds or replaces the vector stored under id. The vector's length
// must equal cfg.Dim.
func (g *Graph) Insert(id uint64, vector []float32) error {
	if err := validateVector(vector, g.cfg.Dim); err != nil {
		return err
	}
	vec := g.prep(vector)

	g.wmu.Lock()
	defer g.wmu.Unlock()
	g.insertLocked(id, vec)
	return nil
}

// insertLocked is Insert after validation. vec is owned by the graph from
// here on. Caller holds wmu.
func (g *Graph) insertLocked(id uint64, vec []float32) {
	if g.cfg.PQ {
		g.insertFlat(id, vec)
		return
	}
	level := g.randomLevel()
	nd := &node{
		id:        id,
		level:     level,
		neighbors: make([][]uint32, level+1),
	}

	// A re-insert of an id already in the graph is deferred into the graph
	// until after the traversal below: that traversal reads the graph
	// (starting from, and possibly passing through, this very id) to find
	// nd's neighbors, and it must see the old, fully-linked node rather
	// than nd's still-empty one. Swapping nd in early — even just to mark
	// the old node deleted — would make id resolve to an edge-less stub
	// mid-traversal, collapsing the graph to a self-loop wherever id was
	// entryPoint or an intermediate hop (caught by TestReinsertPreservesConnectivity).
	slot, existed := g.slots[id]
	if !existed {
		slot = uint32(len(g.ids))
	} else if old := len(g.upper[slot]) - 1; old > level {
		// Other nodes still list slot at its old layers. Landing lower
		// would leave those edges pointing at layers slot lacks, and a
		// later back-link would have to grow g.upper for it, which
		// InsertBatch's parallel link step can't do safely.
		level = old
		nd.level = level
		nd.neighbors = make([][]uint32, level+1)
	}

	if !g.hasEntry {
		g.mu.Lock()
		g.live++
		g.place(slot, nd, vec, existed)
		g.entryPoint = slot
		g.hasEntry = true
		g.maxLevel = level
		g.mu.Unlock()
		return
	}

	entry := g.entryPoint
	curDist := g.dist(vec, g.vec(entry))

	// Phase 1: greedy descent from the top layer down to level+1, keeping
	// only the single closest node found at each layer as the entry point
	// for the next layer down.
	for l := g.maxLevel; l > level; l-- {
		entry, curDist = g.greedyClosest(entry, curDist, vec, l)
	}

	// Phase 2: at each layer from min(level, maxLevel) down to 0, run a
	// beam search of width efConstruction and pick the new node's best M
	// neighbors. The edges back to it are added in phase 3; searching layer
	// l-1 never reads layer l's lists, so deferring them changes nothing.
	for l := min(level, g.maxLevel); l >= 0; l-- {
		candidates := g.searchLayer(vec, entry, g.cfg.EfConstruction, l)

		// On a reinsert, the old node under this same id is still in the graph
		// (see the comment above) and gets discovered by its own traversal —
		// at distance 0, since the vector is unchanged, making it look like
		// the best possible neighbor. Left in, it gets selected as nd's own
		// neighbor: a self-loop that, with a small M, can crowd out every
		// real edge and leave the node effectively disconnected.
		if existed {
			filtered := candidates[:0]
			for _, c := range candidates {
				if c.id != slot {
					filtered = append(filtered, c)
				}
			}
			candidates = filtered
		}

		nd.neighbors[l] = g.selectNeighbors(candidates, g.maxLinks(l))
		if len(candidates) > 0 {
			entry = candidates[0].id
		}
	}

	// Phase 3: link the node in. This is the only part searches wait for.
	g.mu.Lock()
	defer g.mu.Unlock()

	if !existed || g.dead[slot] {
		g.live++
	}
	g.place(slot, nd, vec, existed)

	for l := 0; l <= level; l++ {
		for _, nbr := range g.links(slot, l) {
			g.addLinks(nbr, []uint32{slot}, l, g.maxLinks(l))
		}
	}

	switch {
	case level > g.maxLevel:
		g.maxLevel = level
		g.entryPoint = slot
	case len(g.links(slot, 0)) == 0:
		// No live node was found to connect to at the base layer — every
		// node currently reachable from the entry point is tombstoned
		// (searchLayer's results, which candidates comes from, excludes
		// deleted nodes — see Delete's doc comment). Without this, the
		// entry point would stay pinned to dead nodes with no live path to
		// nd, leaving it permanently unreachable from Search despite being
		// live.
		g.setEntry(slot)
	}
}

// setEntry makes slot the entry point. A search starts at maxLevel, so
// the entry point must reach it; slot gets empty lists for any layers it
// lacks. Caller holds mu.
func (g *Graph) setEntry(slot uint32) {
	g.entryPoint = slot
	g.growUpper(slot, g.maxLevel)
}

// growUpper gives slot layers up to l, empty where it had none. It writes
// g.upper, so callers must hold mu and must not run it in parallel.
func (g *Graph) growUpper(slot uint32, l int) {
	up := g.upper[slot]
	if l == 0 || len(up) > l {
		return
	}
	grown := make([][]uint32, l+1)
	copy(grown, up)
	g.upper[slot] = grown
}

// maxLinks is the most links a node keeps at layer l: M above the base
// layer, 2M at it. A new node picks up to this many too, as Qdrant does.
// hnswlib picks only M at layer 0 and leaves the rest to back-links, which
// on SIFT-1M left the median node with 20 of its 32 slots used and cost
// about 0.1 recall@10 at ef=10.
func (g *Graph) maxLinks(l int) int {
	if l == 0 {
		return 2 * g.cfg.M
	}
	return g.cfg.M
}

// place stores nd, its vector and its staged layer-0 links at slot: a new
// slot is appended, a reinsert replaces the old node so every edge into
// the slot now reaches nd. Caller holds mu.
func (g *Graph) place(slot uint32, nd *node, vec []float32, existed bool) {
	if existed {
		copy(g.vec(slot), vec)
		if g.sq != nil {
			g.encode(vec, g.code(slot))
		}
		g.dead[slot] = false
	} else {
		g.appendVec(vec)
		g.ids = append(g.ids, nd.id)
		g.dead = append(g.dead, false)
		g.slots[nd.id] = slot
	}
	g.setLinks(slot, 0, nd.neighbors[0])
	nd.neighbors[0] = nil
	if len(nd.neighbors) > 1 {
		g.upper[slot] = nd.neighbors
	} else {
		delete(g.upper, slot) // a reinsert can land on fewer layers
	}
}

// addLinks adds edges nbrID -> from[i] at layer l, then prunes nbrID's
// neighbor list back down to mMax with the diversity heuristic if they
// pushed it over. Every node in from must already be placed.
func (g *Graph) addLinks(nbrID uint32, from []uint32, l, mMax int) {
	cur := g.links(nbrID, l)
	for _, newID := range from {
		// A repeated reinsert of newID (unchanged vector) re-selects nbrID
		// as a neighbor on every pass; without this check each pass would
		// append another copy of the same edge, and since every copy sits
		// at the same (shortest) distance, the pruning below keeps them all,
		// eventually crowding out nbrID's real, more distant neighbors.
		if !slices.Contains(cur, newID) {
			cur = append(cur, newID)
		}
	}
	if len(cur) > mMax {
		// Over budget: re-pick nbr's links with the same heuristic Insert uses.
		cands := make([]candidate, len(cur))
		nbrVec := g.vec(nbrID)
		for i, id := range cur {
			cands[i] = candidate{id: id, dist: g.dist(nbrVec, g.vec(id))}
		}
		sort.Slice(cands, func(i, j int) bool { return cands[i].dist < cands[j].dist })
		cur = g.selectNeighbors(cands, mMax)
	}
	g.setLinks(nbrID, l, cur)
}

// greedyClosest walks from entry towards the single closest node to query
// at layer l, used for the coarse descent through the upper, sparse layers.
func (g *Graph) greedyClosest(entry uint32, entryDist float32, query []float32, l int) (uint32, float32) {
	best, bestDist := entry, entryDist
	improved := true
	for improved {
		improved = false
		for _, nbrID := range g.links(best, l) {
			d := g.score(query, nbrID)
			if d < bestDist {
				bestDist = d
				best = nbrID
				improved = true
			}
		}
	}
	return best, bestDist
}

// visitedSet marks slots seen during one traversal. A slot is visited when
// marks[slot] == gen, so starting a new traversal is gen++ rather than
// clearing anything; this is hnswlib's VisitedList. Marks are 16 bits, as
// in hnswlib: one set per search thread costs 2.5 bytes per vector, and
// the clear on wraparound comes once every 65,535 searches.
type visitedSet struct {
	marks []uint16
	// buf owns marks' memory: an anonymous mmap, unmapped by a cleanup once
	// buf is unreachable, so the marks (2.5 bytes per vector each, one set
	// per concurrent search) stay off the Go heap and out of its GC goal.
	buf   *marksBuf
	gen   uint16
	fresh []uint32 // scratch for searchLayer's per-node neighbor batch
	// searchLayer's heaps, kept so their backing arrays are reused instead
	// of regrown from empty on every call.
	frontier minHeap
	results  maxHeap
	sink     float32 // keeps the prefetch reads from being optimized away
}

type marksBuf struct{ b []byte }

func newMarks(n int) (*marksBuf, []uint16) {
	b, mapped := mapBlock(2 * n)
	buf := &marksBuf{b}
	if mapped {
		runtime.AddCleanup(buf, unmapBlock, b)
	}
	return buf, unsafe.Slice((*uint16)(unsafe.Pointer(&b[0])), n)
}

func (v *visitedSet) reset(n int) {
	if len(v.marks) < n {
		v.buf, v.marks = newMarks(n + n/4)
		v.gen = 0
	}
	v.gen++
	if v.gen == 0 { // wrapped: old marks could collide with the new gen
		clear(v.marks)
		v.gen = 1
	}
}

// visit marks slot and reports whether it was already marked.
func (v *visitedSet) visit(slot uint32) bool {
	if v.marks[slot] == v.gen {
		return true
	}
	v.marks[slot] = v.gen
	return false
}

// getVisited and putVisited recycle visited sets through a per-graph free
// list. A sync.Pool is emptied by every GC, and refilling it meant
// allocating and zeroing a 4-byte-per-node array (5 MB at 1M vectors),
// which was over a fifth of search CPU.
func (g *Graph) getVisited() *visitedSet {
	select {
	case v := <-g.visitedFree:
		return v
	default:
		return new(visitedSet)
	}
}

func (g *Graph) putVisited(v *visitedSet) {
	select {
	case g.visitedFree <- v:
	default: // more concurrent searches than slots; let this one go
	}
}

// searchLayer runs a best-first beam search of width ef starting from
// entry, exploring layer l, and returns up to ef candidates sorted closest
// first. This is the workhorse used by both Insert (efConstruction) and
// Search (efSearch).
func (g *Graph) searchLayer(query []float32, entry uint32, ef, l int) []candidate {
	out, _ := g.searchLayerContext(context.Background(), query, entry, ef, l, nil)
	return out
}

// accept, when non-nil, limits results to the ids it returns true for.
// The search still walks through every node, so matches reachable only
// through non-matching ones are found.
func (g *Graph) searchLayerContext(ctx context.Context, query []float32, entry uint32, ef, l int, accept func(uint64) bool) ([]candidate, error) {
	visited, err := g.walkLayer(ctx, query, entry, ef, l, accept)
	defer g.putVisited(visited)
	if err != nil {
		return nil, err
	}
	out := make([]candidate, visited.results.Len())
	for i := len(out) - 1; i >= 0; i-- {
		out[i] = visited.results.pop()
	}
	return out, nil
}

// walkLayer is searchLayerContext leaving its results in the returned
// set's results heap, so a caller can read them without copying. The
// caller must put the set back (putVisited), also on error.
func (g *Graph) walkLayer(ctx context.Context, query []float32, entry uint32, ef, l int, accept func(uint64) bool) (*visitedSet, error) {
	visited := g.getVisited()
	visited.reset(len(g.ids))
	visited.visit(entry)
	entryDist := g.dist(query, g.vec(entry))

	frontier := &visited.frontier
	*frontier = (*frontier)[:0]
	frontier.push(candidate{id: entry, dist: entryDist})

	results := &visited.results
	*results = (*results)[:0]
	if g.keep(entry, accept) {
		results.push(candidate{id: entry, dist: entryDist})
	}

	for frontier.Len() > 0 {
		if err := ctx.Err(); err != nil {
			return visited, err
		}
		c := frontier.pop()
		if results.Len() >= ef && c.dist > (*results)[0].dist {
			break
		}

		// Gather the unvisited neighbors and read every cache line of each
		// vector before scoring any of them. Those reads miss cache
		// independently, so the CPU fetches them in parallel instead of
		// stalling once per neighbor inside the distance loop; it is the
		// software prefetch hnswlib does, which Go has no instruction for.
		fresh := visited.fresh[:0]
		var touch float32
		for _, nbrID := range g.links(c.id, l) {
			if !visited.visit(nbrID) {
				fresh = append(fresh, nbrID)
				v := g.vec(nbrID)
				for i := 0; i < len(v); i += 32 { // one read per 128-byte line
					touch += v[i]
				}
			}
		}
		visited.fresh = fresh
		visited.sink = touch
		for _, nbrID := range fresh {
			d := g.score(query, nbrID)

			if results.Len() < ef || d < (*results)[0].dist {
				frontier.push(candidate{id: nbrID, dist: d})
				if g.keep(nbrID, accept) {
					if results.Len() < ef || results.Len() == 0 {
						results.push(candidate{id: nbrID, dist: d})
					} else {
						results.replaceTop(candidate{id: nbrID, dist: d})
					}
				}
			}
		}
	}
	return visited, nil
}

// keep reports whether slot belongs in search results: it's live and,
// with a filter, accepted.
func (g *Graph) keep(slot uint32, accept func(uint64) bool) bool {
	return !g.dead[slot] && (accept == nil || accept(g.ids[slot]))
}

// ErrFilterUnsupported is returned by SearchFilterContext on a PQ graph.
var ErrFilterUnsupported = errors.New("hnsw: filtered search isn't supported by the pq index")

// selectNeighbors picks up to m links from candidates, which must be
// sorted closest-first and all already placed in the graph. It is the
// heuristic from the HNSW paper (Algorithm 4), as in hnswlib: a candidate
// is kept only if it is closer to the base node than to every link already
// kept. Plain "closest m" tends to spend every link on one tight cluster;
// the heuristic spreads links out, so a greedy search can leave a cluster
// through them, which is what lifts recall at low ef.
func (g *Graph) selectNeighbors(candidates []candidate, m int) []uint32 {
	kept := g.diverse(candidates, m)
	out := make([]uint32, len(kept))
	for i, c := range kept {
		out[i] = c.id
	}
	return out
}

// diverse is selectNeighbors keeping each pick's distance.
func (g *Graph) diverse(candidates []candidate, m int) []candidate {
	out := make([]candidate, 0, m)
	for _, c := range candidates {
		if len(out) >= m {
			break
		}
		v := g.vec(c.id)
		keep := true
		for _, kept := range out {
			if g.dist(v, g.vec(kept.id)) < c.dist {
				keep = false
				break
			}
		}
		if keep {
			out = append(out, c)
		}
	}
	return out
}

// NodeState is the exported, serializable state of one graph node, used by
// the snapshot package to persist and restore the graph without paying the
// cost of re-running graph construction (level assignment + neighbor
// selection) for every node on every restart.
type NodeState struct {
	ID        uint64
	Vector    []float32
	Level     int
	Neighbors [][]uint64
	Deleted   bool
}

// Snapshot returns the exported state of every node currently in the
// graph, in an unspecified order, along with the entry point and max
// level needed to resume search without rebuilding.
func (g *Graph) Snapshot() (nodes []NodeState, entryPoint uint64, maxLevel int, hasEntry bool) {
	if g.mem.file != nil {
		// Copying every vector read the whole file back into memory.
		defer func() {
			g.wmu.Lock()
			g.releaseVectors()
			g.wmu.Unlock()
		}()
	}
	g.mu.RLock()
	defer g.mu.RUnlock()

	nodes = make([]NodeState, 0, len(g.ids))
	for slot, id := range g.ids {
		neighbors := make([][]uint64, max(1, len(g.upper[uint32(slot)])))
		for l := range neighbors {
			ns := g.links(uint32(slot), l)
			ids := make([]uint64, len(ns))
			for i, slot := range ns {
				ids[i] = g.ids[slot]
			}
			neighbors[l] = ids
		}
		nodes = append(nodes, NodeState{
			ID:        id,
			Vector:    append([]float32(nil), g.vec(uint32(slot))...),
			Level:     len(neighbors) - 1,
			Neighbors: neighbors,
			Deleted:   g.dead[slot],
		})
	}
	if g.hasEntry {
		entryPoint = g.ids[g.entryPoint]
	}
	return nodes, entryPoint, g.maxLevel, g.hasEntry
}

// BeginRestore, RestoreNode and EndRestore rebuild a fresh, empty graph
// from a snapshot one node at a time, so a loader never needs every node's
// state in memory at once. ids lists every node's id, in the order
// RestoreNode will be called. The neighbor lists are trusted as-is rather
// than recomputed, so this is only valid for a snapshot of an
// equivalently-configured graph, and the graph must not be used by anyone
// else until EndRestore returns. Each step reports false if the snapshot
// is inconsistent: a repeated id here, a bad node in RestoreNode, or an
// unknown entry point or missing nodes in EndRestore.
func (g *Graph) BeginRestore(ids []uint64) bool {
	for i, id := range ids {
		if _, dup := g.slots[id]; dup {
			return false
		}
		g.slots[id] = uint32(i)
	}
	g.restoreMark = make([]uint32, len(ids))
	return true
}

// RestoreNode appends ns as the next node. It may change ns.Vector, and
// keeps no reference to ns, so the caller can reuse its buffers.
func (g *Graph) RestoreNode(ns NodeState) bool {
	slot := uint32(len(g.ids))
	if s, ok := g.slots[ns.ID]; !ok || s != slot || ns.Level < 0 || len(ns.Neighbors) != ns.Level+1 || len(ns.Vector) != g.cfg.Dim {
		return false
	}
	if g.unit {
		normalize(ns.Vector) // no-op for snapshots written since cosine vectors were stored unit length
	}
	var up [][]uint32
	if ns.Level > 0 {
		up = make([][]uint32, ns.Level+1)
		g.upper[slot] = up
	}
	g.appendVec(ns.Vector)
	g.ids = append(g.ids, ns.ID)
	g.dead = append(g.dead, ns.Deleted)
	if !ns.Deleted {
		g.live++
	}
	for l, ids := range ns.Neighbors {
		// restoreMark[s] == stamp means s is already in this layer's list,
		// so repeats are caught without a set per list.
		g.restoreStamp++
		out := make([]uint32, 0, len(ids))
		for _, id := range ids {
			s, ok := g.slots[id]
			if !ok || s == slot || g.restoreMark[s] == g.restoreStamp {
				return false
			}
			g.restoreMark[s] = g.restoreStamp
			out = append(out, s)
		}
		if l == 0 {
			g.setLinks(slot, 0, out) // keeps the first 2M
		} else {
			up[l] = out
		}
	}
	return true
}

// EndRestore sets the entry point and max level once every node is in.
func (g *Graph) EndRestore(entryPoint uint64, maxLevel int, hasEntry bool) bool {
	g.restoreMark = nil
	if len(g.ids) != len(g.slots) {
		return false
	}
	if hasEntry {
		slot, ok := g.slots[entryPoint]
		if !ok {
			return false
		}
		g.entryPoint = slot
	}
	g.maxLevel = maxLevel
	g.hasEntry = hasEntry
	if hasEntry {
		g.growUpper(g.entryPoint, maxLevel) // snapshots from before setEntry
	}
	if g.cfg.PQ {
		g.maybeTrainPQ()
	}
	return true
}

// Delete soft-deletes id: it is excluded from future Search results and
// from being selected as a neighbor of newly inserted nodes, but its graph
// edges are left intact so traversal through it still works. This mirrors
// hnswlib's mark_deleted and avoids the cost of a full graph repair.
func (g *Graph) Delete(id uint64) error {
	g.wmu.Lock()
	defer g.wmu.Unlock()
	g.mu.Lock()
	defer g.mu.Unlock()
	slot, ok := g.slots[id]
	if !ok || g.dead[slot] {
		return ErrNotFound
	}
	g.dead[slot] = true
	g.live--
	if g.pqPending != nil {
		g.pqPending[id] = struct{}{}
	}
	if g.pq != nil {
		g.pq.ivf.Delete(id)
	}
	return nil
}

// SearchResult is one match returned by Search.
type SearchResult struct {
	ID       uint64
	Distance float32
}

// Search returns up to topK nearest neighbors of query. ef controls the
// candidate beam width at layer 0; it must be >= topK for useful recall
// and is typically swept between topK and a few hundred to trade latency
// for accuracy.
func (g *Graph) Search(query []float32, topK, ef int) ([]SearchResult, error) {
	return g.SearchContext(context.Background(), query, topK, ef)
}

// SearchContext is Search with cooperative cancellation during traversal.
func (g *Graph) SearchContext(ctx context.Context, query []float32, topK, ef int) ([]SearchResult, error) {
	return g.SearchFilterContext(ctx, query, topK, ef, nil)
}

// SearchFilterContext is SearchContext returning only ids accept returns
// true for (all of them when accept is nil). ef counts matches, so the
// search widens until it has ef of them or runs out of graph. accept is
// called with the graph's read lock held and must not call back into it.
// A PQ graph doesn't support it and returns ErrFilterUnsupported.
func (g *Graph) SearchFilterContext(ctx context.Context, query []float32, topK, ef int, accept func(uint64) bool) ([]SearchResult, error) {
	if err := validateVector(query, g.cfg.Dim); err != nil {
		return nil, err
	}
	if topK <= 0 {
		return nil, nil
	}
	if ef < topK {
		ef = topK
	}
	if g.cfg.PQ {
		if accept != nil {
			return nil, ErrFilterUnsupported
		}
		return g.searchPQ(ctx, query, topK, ef)
	}
	if g.unit {
		query = g.prep(query)
	}

	g.mu.RLock()
	defer g.mu.RUnlock()

	if !g.hasEntry {
		return nil, nil
	}
	if g.sq != nil {
		return g.searchSQ(ctx, query, topK, ef, accept)
	}

	entry := g.entryPoint
	curDist := g.dist(query, g.vec(entry))
	for l := g.maxLevel; l > 0; l-- {
		if err := ctx.Err(); err != nil {
			return nil, err
		}
		entry, curDist = g.greedyClosest(entry, curDist, query, l)
	}

	visited, err := g.walkLayer(ctx, query, entry, ef, 0, accept)
	defer g.putVisited(visited)
	if err != nil {
		return nil, err
	}
	// The results heap pops farthest first: drop all but the topK
	// closest, then fill the answer from the back.
	results := &visited.results
	for results.Len() > topK {
		results.pop()
	}
	out := make([]SearchResult, results.Len())
	for i := len(out) - 1; i >= 0; i-- {
		c := results.pop()
		out[i] = SearchResult{ID: g.ids[c.id], Distance: c.dist}
	}
	return out, nil
}

// ExactSearch scores query against each id in ids by brute force and
// returns the topK closest live ones. It is for small candidate sets, such
// as the vectors matching a selective metadata filter, where scanning is
// both exact and cheaper than walking the graph. Unknown and deleted ids
// are skipped.
func (g *Graph) ExactSearch(query []float32, ids []uint64, topK int) ([]SearchResult, error) {
	return g.ExactSearchContext(context.Background(), query, ids, topK)
}

// ExactSearchContext is ExactSearch with cooperative cancellation.
func (g *Graph) ExactSearchContext(ctx context.Context, query []float32, ids []uint64, topK int) ([]SearchResult, error) {
	if err := validateVector(query, g.cfg.Dim); err != nil {
		return nil, err
	}
	if topK <= 0 {
		return nil, nil
	}
	if g.unit {
		query = g.prep(query)
	}
	g.mu.RLock()
	defer g.mu.RUnlock()

	h := newMaxHeap()
	for i, id := range ids {
		if i&255 == 0 {
			if err := ctx.Err(); err != nil {
				return nil, err
			}
		}
		slot, ok := g.slots[id]
		if !ok || g.dead[slot] {
			continue
		}
		d := g.dist(query, g.vec(slot))
		if h.Len() < topK {
			h.push(candidate{id: slot, dist: d})
		} else if d < (*h)[0].dist {
			h.replaceTop(candidate{id: slot, dist: d})
		}
	}
	out := make([]SearchResult, h.Len())
	for i := len(out) - 1; i >= 0; i-- {
		c := h.pop()
		out[i] = SearchResult{ID: g.ids[c.id], Distance: c.dist}
	}
	return out, nil
}
