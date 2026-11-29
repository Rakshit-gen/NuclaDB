package engine

import (
	"context"
	"encoding/base64"
	"encoding/binary"
	"errors"
	"fmt"
	"math"
	"slices"
	"strings"

	"github.com/Rakshit-gen/nucladb/internal/index/hnsw"
)

// A named vector is a second (third, ...) dense vector on a record, such
// as a title embedding next to a body embedding, searched with its own
// HNSW graph. It is stored in the record's metadata under NamedPrefix+name
// as base64 little-endian float32s, so the log, snapshots, replication and
// backups carry it like any metadata. The graphs live only in memory.
// Known limit: they are rebuilt from metadata when a tenant opens, which
// costs about what inserting those vectors did; persist them with the
// snapshot if restarts of large tenants get slow.
const NamedPrefix = typedMark + "vec:"

// MaxNamedVectors bounds the named vectors on one record.
const MaxNamedVectors = 8

// ErrBadNamedVector is returned for a malformed named vector, or a search
// naming one the tenant doesn't have.
var ErrBadNamedVector = errors.New("engine: bad named vector")

// ValidVectorName reports whether name can name a vector: 1 to 64 letters,
// digits, '_' or '-'.
func ValidVectorName(name string) bool {
	if name == "" || len(name) > 64 {
		return false
	}
	for _, r := range name {
		if !(r >= 'a' && r <= 'z' || r >= 'A' && r <= 'Z' || r >= '0' && r <= '9' || r == '_' || r == '-') {
			return false
		}
	}
	return true
}

// EncodeNamed checks a named vector and returns its stored form.
func EncodeNamed(name string, v []float32) (string, error) {
	if !ValidVectorName(name) {
		return "", fmt.Errorf("%w: name %q: use 1 to 64 letters, digits, _ or -", ErrBadNamedVector, name)
	}
	if len(v) == 0 {
		return "", fmt.Errorf("%w: %q is empty", ErrBadNamedVector, name)
	}
	b := make([]byte, 4*len(v))
	for i, x := range v {
		if math.IsNaN(float64(x)) || math.IsInf(float64(x), 0) {
			return "", fmt.Errorf("%w: %q has a value that is not finite", ErrBadNamedVector, name)
		}
		binary.LittleEndian.PutUint32(b[4*i:], math.Float32bits(x))
	}
	return base64.StdEncoding.EncodeToString(b), nil
}

// DecodeNamed parses EncodeNamed's form.
func DecodeNamed(s string) ([]float32, bool) {
	b, err := base64.StdEncoding.DecodeString(s)
	if err != nil || len(b) == 0 || len(b)%4 != 0 {
		return nil, false
	}
	v := make([]float32, len(b)/4)
	for i := range v {
		v[i] = math.Float32frombits(binary.LittleEndian.Uint32(b[4*i:]))
	}
	return v, true
}

// namedVectors returns md's named vectors by name.
func namedVectors(md map[string]string) map[string]string {
	var out map[string]string
	for k, v := range md {
		if name, ok := strings.CutPrefix(k, NamedPrefix); ok {
			if out == nil {
				out = map[string]string{}
			}
			out[name] = v
		}
	}
	return out
}

// checkNamed validates md's named vectors against the sizes this tenant
// already uses. The first vector stored under a name fixes its size.
// Known limit: two writes racing to start a name with different sizes
// both pass; the one applied second is stored but not indexed.
func (e *Engine) checkNamed(md map[string]string) error {
	named := namedVectors(md)
	if len(named) > MaxNamedVectors {
		return fmt.Errorf("%w: at most %d per vector", ErrBadNamedVector, MaxNamedVectors)
	}
	for name, s := range named {
		v, ok := DecodeNamed(s)
		if !ok || !ValidVectorName(name) {
			return fmt.Errorf("%w: %q is malformed", ErrBadNamedVector, name)
		}
		if _, err := EncodeNamed(name, v); err != nil {
			return err
		}
		if m := e.cfg.Metric; m != nil && m.Name() == "cosine" && !slices.ContainsFunc(v, func(x float32) bool { return x != 0 }) {
			return fmt.Errorf("%w: %q: %w", ErrBadNamedVector, name, ErrZeroVector)
		}
		if g := e.namedGraph(name); g != nil && g.Config().Dim != len(v) {
			return fmt.Errorf("%w: this tenant's %q vectors have %d numbers, got %d", ErrBadNamedVector, name, g.Config().Dim, len(v))
		}
	}
	return nil
}

func (e *Engine) namedGraph(name string) *hnsw.Graph {
	e.namedMu.RLock()
	defer e.namedMu.RUnlock()
	return e.named[name]
}

// NamedVectors lists the tenant's vector names and sizes.
func (e *Engine) NamedVectors() map[string]int {
	e.namedMu.RLock()
	defer e.namedMu.RUnlock()
	out := make(map[string]int, len(e.named))
	for name, g := range e.named {
		out[name] = g.Config().Dim
	}
	return out
}

func (e *Engine) newNamedGraph(dim int) *hnsw.Graph {
	cfg := e.cfg
	cfg.Dim, cfg.PQ, cfg.SQ, cfg.VectorDir = dim, false, false, ""
	return hnsw.New(cfg)
}

// buildNamed builds every named graph from stored metadata, in id order
// so the first vector under a name fixes its size the same way each time.
func (e *Engine) buildNamed(metadata map[uint64]map[string]string) map[string]*hnsw.Graph {
	ids := make([]uint64, 0, len(metadata))
	for id, md := range metadata {
		if namedVectors(md) != nil {
			ids = append(ids, id)
		}
	}
	slices.Sort(ids)
	type batch struct {
		ids  []uint64
		vecs [][]float32
	}
	batches := map[string]*batch{}
	for _, id := range ids {
		for name, s := range namedVectors(metadata[id]) {
			v, ok := DecodeNamed(s)
			if !ok {
				continue
			}
			b := batches[name]
			if b == nil {
				b = &batch{}
				batches[name] = b
			}
			if len(b.vecs) > 0 && len(b.vecs[0]) != len(v) {
				continue
			}
			b.ids, b.vecs = append(b.ids, id), append(b.vecs, v)
		}
	}
	out := make(map[string]*hnsw.Graph, len(batches))
	for name, b := range batches {
		g := e.newNamedGraph(len(b.vecs[0]))
		_ = g.InsertBatch(b.ids, b.vecs) // checked when written
		out[name] = g
	}
	return out
}

// setNamed brings the named graphs in step with id's change from old to
// md. Caller holds e.mu, not metaMu: graph inserts are slow, and searches
// only need the graphs' own locks.
func (e *Engine) setNamed(id uint64, old, md map[string]string) {
	before, after := namedVectors(old), namedVectors(md)
	for name := range before {
		if _, kept := after[name]; !kept {
			if g := e.namedGraph(name); g != nil {
				_ = g.Delete(id)
				// A name with no vectors left is gone, as it would be
				// after a rebuild, so its size no longer binds new ones.
				if g.Len() == 0 {
					e.namedMu.Lock()
					delete(e.named, name)
					e.namedMu.Unlock()
				}
			}
		}
	}
	for name, s := range after {
		if before[name] == s {
			continue
		}
		v, ok := DecodeNamed(s)
		if !ok {
			continue
		}
		e.namedMu.Lock()
		g := e.named[name]
		if g == nil {
			g = e.newNamedGraph(len(v))
			e.named[name] = g
		}
		e.namedMu.Unlock()
		_ = g.Insert(id, v) // a size mismatch was refused when written, bar the race in checkNamed
	}
}

// SearchNamedContext is SearchContext over the vectors named name.
func (e *Engine) SearchNamedContext(ctx context.Context, name string, query []float32, topK, ef int, filters []Filter) ([]Result, error) {
	g := e.namedGraph(name)
	if g == nil {
		return nil, fmt.Errorf("%w: this tenant has no vectors named %q", ErrBadNamedVector, name)
	}
	if d := g.Config().Dim; len(query) != d {
		return nil, fmt.Errorf("%w: this tenant's %q vectors have %d numbers, got %d", ErrBadNamedVector, name, d, len(query))
	}
	return e.searchGraph(ctx, g, query, topK, ef, filters)
}
