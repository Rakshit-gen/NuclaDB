package hnsw

// candidate is a node reachable during graph traversal, paired with its
// distance to the current query vector.
type candidate struct {
	id   uint32 // node slot, see Graph.nodes
	dist float32
}

// minHeap pops the closest candidate first; used for the traversal frontier.
// maxHeap pops the farthest first; used to keep a bounded best-so-far set,
// evicting the worst entry as better ones arrive.
//
// These are typed binary heaps rather than container/heap: its Push and Pop
// take interface{}, which boxed every candidate into its own allocation on
// the search hot path.
type (
	minHeap []candidate
	maxHeap []candidate
)

func newMinHeap() *minHeap { return &minHeap{} }
func newMaxHeap() *maxHeap { return &maxHeap{} }

func (h minHeap) Len() int { return len(h) }
func (h maxHeap) Len() int { return len(h) }

// The two heaps are written out separately, with the comparison inline,
// instead of sharing code through a comparison function: Go doesn't
// inline a call through a function value, and on the search path that
// call made popping a third of the time of a whole search.

func (h *minHeap) push(c candidate) {
	*h = append(*h, c)
	q := *h
	i := len(q) - 1
	for i > 0 {
		p := (i - 1) / 2
		if q[p].dist <= c.dist {
			break
		}
		q[i] = q[p]
		i = p
	}
	q[i] = c
}

func (h *minHeap) pop() candidate {
	q := *h
	top := q[0]
	n := len(q) - 1
	last := q[n]
	q = q[:n]
	*h = q
	if n > 0 {
		i := 0
		for {
			c := 2*i + 1
			if c >= n {
				break
			}
			if r := c + 1; r < n && q[r].dist < q[c].dist {
				c = r
			}
			if last.dist <= q[c].dist {
				break
			}
			q[i] = q[c]
			i = c
		}
		q[i] = last
	}
	return top
}

func (h *maxHeap) push(c candidate) {
	*h = append(*h, c)
	q := *h
	i := len(q) - 1
	for i > 0 {
		p := (i - 1) / 2
		if q[p].dist >= c.dist {
			break
		}
		q[i] = q[p]
		i = p
	}
	q[i] = c
}

func (h *maxHeap) pop() candidate {
	q := *h
	top := q[0]
	n := len(q) - 1
	last := q[n]
	q = q[:n]
	*h = q
	if n > 0 {
		q.down(last)
	}
	return top
}

// replaceTop swaps the farthest candidate for c in one pass, the same as
// pop then push but with a single walk down the heap.
func (h maxHeap) replaceTop(c candidate) { h.down(c) }

// down places c at the root and walks it down to its place.
func (q maxHeap) down(c candidate) {
	n := len(q)
	i := 0
	for {
		k := 2*i + 1
		if k >= n {
			break
		}
		if r := k + 1; r < n && q[r].dist > q[k].dist {
			k = r
		}
		if c.dist >= q[k].dist {
			break
		}
		q[i] = q[k]
		i = k
	}
	q[i] = c
}
