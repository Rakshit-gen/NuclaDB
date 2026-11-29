package engine

import (
	"cmp"
	"errors"
	"fmt"
	"math"
	"slices"
	"strconv"
	"strings"
	"unicode"
)

// A vector's text and sparse vector live in its metadata under these
// reserved keys, so they are logged, replicated and snapshotted with it.
// API writes can't set a key starting with 0x1e themselves.
const (
	TextKey   = typedMark + "text"
	SparseKey = typedMark + "sparse"
)

// BM25 parameters, the usual defaults.
const (
	bm25K1 = 1.2
	bm25B  = 0.75
)

// MaxSparseEntries bounds a sparse vector's nonzero entries.
const MaxSparseEntries = 1024

// ErrBadSparse is returned for a malformed sparse vector.
var ErrBadSparse = errors.New("engine: bad sparse vector")

// tokenize lowercases s and splits it into runs of letters and digits.
// Known limit: no stemming, stop words or language-aware splitting, so
// "runs" doesn't match "running" and CJK text without spaces is one token.
func tokenize(s string) []string {
	return strings.FieldsFunc(strings.ToLower(s), func(r rune) bool {
		return !unicode.IsLetter(r) && !unicode.IsNumber(r)
	})
}

// ValidateSparse checks that the sparse vector has unique indices and
// finite values.
func ValidateSparse(indices []uint32, values []float32) error {
	if len(indices) != len(values) {
		return fmt.Errorf("%w: %d indices but %d values", ErrBadSparse, len(indices), len(values))
	}
	if len(indices) > MaxSparseEntries {
		return fmt.Errorf("%w: at most %d entries", ErrBadSparse, MaxSparseEntries)
	}
	seen := make(map[uint32]struct{}, len(indices))
	for i, idx := range indices {
		v := float64(values[i])
		if math.IsNaN(v) || math.IsInf(v, 0) {
			return fmt.Errorf("%w: value at index %d is not finite", ErrBadSparse, idx)
		}
		if _, dup := seen[idx]; dup {
			return fmt.Errorf("%w: index %d appears twice", ErrBadSparse, idx)
		}
		seen[idx] = struct{}{}
	}
	return nil
}

// EncodeSparse returns the stored form, "index:value" pairs separated
// by spaces. Zero values are dropped.
func EncodeSparse(indices []uint32, values []float32) (string, error) {
	if err := ValidateSparse(indices, values); err != nil {
		return "", err
	}
	var b strings.Builder
	for i, idx := range indices {
		v := values[i]
		if v == 0 {
			continue
		}
		if b.Len() > 0 {
			b.WriteByte(' ')
		}
		b.WriteString(strconv.FormatUint(uint64(idx), 10))
		b.WriteByte(':')
		b.WriteString(strconv.FormatFloat(float64(v), 'g', -1, 32))
	}
	return b.String(), nil
}

// DecodeSparse parses EncodeSparse's form, in stored order.
func DecodeSparse(s string) (indices []uint32, values []float32) {
	for _, pair := range strings.Fields(s) {
		i, v, ok := strings.Cut(pair, ":")
		if !ok {
			continue
		}
		idx, err1 := strconv.ParseUint(i, 10, 32)
		val, err2 := strconv.ParseFloat(v, 32)
		if err1 != nil || err2 != nil {
			continue
		}
		indices = append(indices, uint32(idx))
		values = append(values, float32(val))
	}
	return indices, values
}

// keywordIndex holds the BM25 and sparse inverted indexes. Guarded by
// Engine.metaMu, like the metadata it is built from.
type keywordIndex struct {
	terms    map[string]map[uint64]uint32 // term -> id -> count in that text
	docLen   map[uint64]uint32            // id -> tokens in its text
	totalLen uint64
	sparse   map[uint32]map[uint64]float32 // dimension -> id -> value
}

func newKeywordIndex(metadata map[uint64]map[string]string) *keywordIndex {
	k := &keywordIndex{
		terms:  map[string]map[uint64]uint32{},
		docLen: map[uint64]uint32{},
		sparse: map[uint32]map[uint64]float32{},
	}
	for id, md := range metadata {
		k.add(id, md)
	}
	return k
}

func (k *keywordIndex) add(id uint64, md map[string]string) {
	if text, ok := md[TextKey]; ok {
		toks := tokenize(text)
		for _, t := range toks {
			ids := k.terms[t]
			if ids == nil {
				ids = map[uint64]uint32{}
				k.terms[t] = ids
			}
			ids[id]++
		}
		k.docLen[id] = uint32(len(toks))
		k.totalLen += uint64(len(toks))
	}
	if s, ok := md[SparseKey]; ok {
		idx, vals := DecodeSparse(s)
		for i, d := range idx {
			ids := k.sparse[d]
			if ids == nil {
				ids = map[uint64]float32{}
				k.sparse[d] = ids
			}
			ids[id] = vals[i]
		}
	}
}

func (k *keywordIndex) remove(id uint64, md map[string]string) {
	if text, ok := md[TextKey]; ok {
		for _, t := range tokenize(text) {
			delete(k.terms[t], id)
			if len(k.terms[t]) == 0 {
				delete(k.terms, t)
			}
		}
		k.totalLen -= uint64(k.docLen[id])
		delete(k.docLen, id)
	}
	if s, ok := md[SparseKey]; ok {
		idx, _ := DecodeSparse(s)
		for _, d := range idx {
			delete(k.sparse[d], id)
			if len(k.sparse[d]) == 0 {
				delete(k.sparse, d)
			}
		}
	}
}

// separatelyIndexed reports keys the filter index skips: their values
// are whole texts, sparse or named vectors, not something a filter
// matches. Replacing metadata keeps them.
func separatelyIndexed(key string) bool {
	return key == TextKey || key == SparseKey || strings.HasPrefix(key, NamedPrefix)
}

// TextStats are the counts BM25 scores a query with: texts, the words
// across them, and how many texts hold each query word. A cluster sums
// them over its shards so every shard scores a text the same way.
type TextStats struct {
	Docs, Words uint64
	DocFreq     map[string]uint64
}

// TextStats reports this engine's counts for query's words.
func (e *Engine) TextStats(query string) TextStats {
	e.metaMu.RLock()
	defer e.metaMu.RUnlock()
	k := e.keyword
	st := TextStats{Docs: uint64(len(k.docLen)), Words: k.totalLen, DocFreq: map[string]uint64{}}
	for _, t := range tokenize(query) {
		st.DocFreq[t] = uint64(len(k.terms[t]))
	}
	return st
}

// SearchText ranks the vectors whose text shares words with query by
// BM25. Scores are negated so lower is better, as for distances. With
// stats, those counts are used instead of this engine's own.
// Known limit: scores every text containing a query word, with no
// early-termination pruning (WAND); fine for a few million short texts.
func (e *Engine) SearchText(query string, topK int, filters []Filter, stats *TextStats) ([]Result, error) {
	if err := validFilters(filters); err != nil {
		return nil, err
	}
	e.metaMu.RLock()
	defer e.metaMu.RUnlock()
	k := e.keyword
	n, words := float64(len(k.docLen)), float64(k.totalLen)
	if stats != nil {
		n, words = float64(stats.Docs), float64(stats.Words)
	}
	if n == 0 || len(k.docLen) == 0 {
		return nil, nil
	}
	avg := words / n
	if avg == 0 {
		avg = 1
	}
	scores := map[uint64]float64{}
	seen := map[string]bool{}
	for _, t := range tokenize(query) {
		if seen[t] {
			continue
		}
		seen[t] = true
		ids := k.terms[t]
		if len(ids) == 0 {
			continue
		}
		df := float64(len(ids))
		if stats != nil {
			// A shard's own count is a floor: stats gathered a moment
			// ago can miss texts written since.
			df = max(df, float64(stats.DocFreq[t]))
		}
		idf := math.Log(1 + (n-df+0.5)/(df+0.5))
		for id, tf := range ids {
			f := float64(tf)
			norm := bm25K1 * (1 - bm25B + bm25B*float64(k.docLen[id])/avg)
			scores[id] += idf * f * (bm25K1 + 1) / (f + norm)
		}
	}
	return e.topScored(scores, topK, filters), nil
}

// SearchSparse ranks vectors by the dot product of their sparse vector
// with query, negated so lower is better.
func (e *Engine) SearchSparse(indices []uint32, values []float32, topK int, filters []Filter) ([]Result, error) {
	if err := ValidateSparse(indices, values); err != nil {
		return nil, err
	}
	if err := validFilters(filters); err != nil {
		return nil, err
	}
	e.metaMu.RLock()
	defer e.metaMu.RUnlock()
	scores := map[uint64]float64{}
	for i, d := range indices {
		q := float64(values[i])
		for id, v := range e.keyword.sparse[d] {
			scores[id] += q * float64(v)
		}
	}
	return e.topScored(scores, topK, filters), nil
}

// topScored returns the topK highest scores among ids matching filters,
// as Results with Distance -score. Caller holds metaMu.
func (e *Engine) topScored(scores map[uint64]float64, topK int, filters []Filter) []Result {
	out := make([]Result, 0, len(scores))
	for id, s := range scores {
		if s <= 0 {
			continue
		}
		md := e.metadata[id]
		if len(filters) > 0 && !matchesFilters(md, filters) {
			continue
		}
		out = append(out, Result{ID: id, Distance: float32(max(-math.MaxFloat32, -s))})
	}
	slices.SortFunc(out, func(a, b Result) int {
		if c := cmp.Compare(a.Distance, b.Distance); c != 0 {
			return c
		}
		return cmp.Compare(a.ID, b.ID)
	})
	if len(out) > topK {
		out = out[:topK]
	}
	for i := range out {
		out[i].Metadata = cloneMetadata(e.metadata[out[i].ID])
	}
	return out
}
