package engine

import (
	"cmp"
	"math"
	"slices"
	"strconv"
)

// filterIndex lets a filtered search or listing find the ids a filter
// allows without checking every vector. Guarded by Engine.metaMu.
type filterIndex struct {
	// postings maps "key\x00value" to the ids with that pair, for eq and in.
	postings map[string]map[uint64]struct{}
	// has maps a key to the ids that have it, for exists.
	has map[string]map[uint64]struct{}
	// nums holds each key's distinct numeric values, for range filters.
	nums map[string]*numIndex
}

func postingKey(k, v string) string { return k + "\x00" + v }

func newFilterIndex(metadata map[uint64]map[string]string) *filterIndex {
	x := &filterIndex{
		postings: map[string]map[uint64]struct{}{},
		has:      map[string]map[uint64]struct{}{},
		nums:     map[string]*numIndex{},
	}
	for id, md := range metadata {
		x.add(id, md)
	}
	for _, n := range x.nums {
		n.merge(nil)
	}
	return x
}

func addID(m map[string]map[uint64]struct{}, key string, id uint64) (created bool) {
	ids := m[key]
	if ids == nil {
		ids = map[uint64]struct{}{}
		m[key] = ids
		created = true
	}
	ids[id] = struct{}{}
	return created
}

func removeID(m map[string]map[uint64]struct{}, key string, id uint64) (emptied bool) {
	ids, ok := m[key]
	if !ok {
		return false
	}
	delete(ids, id)
	if len(ids) == 0 {
		delete(m, key)
		return true
	}
	return false
}

// number is v as a range filter reads it, if it reads as one at all.
func number(v string) (float64, bool) {
	x, err := strconv.ParseFloat(v, 64)
	return x, err == nil && !math.IsNaN(x) // NaN never compares true
}

func (x *filterIndex) add(id uint64, md map[string]string) {
	for k, v := range md {
		if separatelyIndexed(k) {
			continue
		}
		addID(x.has, k, id)
		for _, s := range scalars(v) {
			if !addID(x.postings, postingKey(k, s), id) {
				continue
			}
			if f, ok := number(s); ok {
				n := x.nums[k]
				if n == nil {
					n = &numIndex{}
					x.nums[k] = n
				}
				n.pending = append(n.pending, numVal{f, s})
				if len(n.pending) >= n.mergeAt() {
					n.merge(x.live(k))
				}
			}
		}
	}
}

func (x *filterIndex) remove(id uint64, md map[string]string) {
	for k, v := range md {
		if separatelyIndexed(k) {
			continue
		}
		removeID(x.has, k, id)
		for _, s := range scalars(v) {
			if !removeID(x.postings, postingKey(k, s), id) {
				continue
			}
			if n := x.nums[k]; n != nil {
				if _, ok := number(s); ok {
					n.stale++
					if n.stale >= n.mergeAt() {
						n.merge(x.live(k))
					}
				}
			}
		}
	}
}

func (x *filterIndex) live(k string) func(string) bool {
	return func(s string) bool { return len(x.postings[postingKey(k, s)]) > 0 }
}

// sets returns the id sets f allows, whose union holds every match of f
// (and perhaps ids f rejects), and their total size. ok is false when f
// can't be narrowed this way, or when the total would pass limit.
func (x *filterIndex) sets(f Filter, limit int) (sets []map[uint64]struct{}, size int, ok bool) {
	add := func(p map[uint64]struct{}) bool {
		if len(p) > 0 {
			sets, size = append(sets, p), size+len(p)
		}
		return size <= limit
	}
	switch f.Op {
	case OpEq, OpIn:
		for i, v := range f.Values {
			if slices.Contains(f.Values[:i], v) {
				continue
			}
			if !add(x.postings[postingKey(f.Key, v)]) {
				return nil, 0, false
			}
		}
		return sets, size, true
	case OpExists:
		return sets, size, add(x.has[f.Key])
	case OpGt, OpGte, OpLt, OpLte:
		n := x.nums[f.Key]
		if n == nil {
			return nil, 0, true // no numbers under this key: nothing matches
		}
		lo, hi := n.span(f)
		if hi-lo-n.stale > limit { // each live value has at least one id
			return nil, 0, false
		}
		visit := func(v numVal) bool {
			return !f.matchOne(v.text) || add(x.postings[postingKey(f.Key, v.text)])
		}
		for _, v := range n.sorted[lo:hi] {
			if !visit(v) {
				return nil, 0, false
			}
		}
		for _, v := range n.pending {
			if !visit(v) {
				return nil, 0, false
			}
		}
		return sets, size, true
	}
	return nil, 0, false
}

// numIndex is one key's distinct numeric values: a sorted slice plus
// recent additions not yet merged into it. Values whose ids are all gone
// stay until the next merge and count as stale.
type numIndex struct {
	sorted  []numVal
	pending []numVal
	stale   int
}

type numVal struct {
	x    float64
	text string
}

func compareNum(a, b numVal) int {
	if c := cmp.Compare(a.x, b.x); c != 0 {
		return c
	}
	return cmp.Compare(a.text, b.text)
}

// mergeAt grows with the index, so merging costs O(log n) amortized per
// write while a range query scans at most 1/16 of the values unsorted.
func (n *numIndex) mergeAt() int { return max(1024, len(n.sorted)/16) }

// merge sorts pending into sorted, dropping values live says are gone (nil
// keeps all) and repeats.
func (n *numIndex) merge(live func(string) bool) {
	slices.SortFunc(n.pending, compareNum)
	out := make([]numVal, 0, len(n.sorted)+len(n.pending))
	i, j := 0, 0
	for i < len(n.sorted) || j < len(n.pending) {
		var v numVal
		if j == len(n.pending) || (i < len(n.sorted) && compareNum(n.sorted[i], n.pending[j]) <= 0) {
			v, i = n.sorted[i], i+1
		} else {
			v, j = n.pending[j], j+1
		}
		if (len(out) > 0 && out[len(out)-1].text == v.text) || (live != nil && !live(v.text)) {
			continue
		}
		out = append(out, v)
	}
	n.sorted, n.pending, n.stale = out, nil, 0
}

// span is the range of sorted that f's comparison can match.
func (n *numIndex) span(f Filter) (lo, hi int) {
	want, _ := strconv.ParseFloat(f.Values[0], 64)
	first := func(pred func(float64) bool) int {
		i, _ := slices.BinarySearchFunc(n.sorted, true, func(v numVal, _ bool) int {
			if pred(v.x) {
				return 1
			}
			return -1
		})
		return i
	}
	switch f.Op {
	case OpGt:
		return first(func(x float64) bool { return x > want }), len(n.sorted)
	case OpGte:
		return first(func(x float64) bool { return x >= want }), len(n.sorted)
	case OpLt:
		return 0, first(func(x float64) bool { return x >= want })
	default:
		return 0, first(func(x float64) bool { return x > want })
	}
}
