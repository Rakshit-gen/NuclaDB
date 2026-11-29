package engine

import (
	"slices"
	"testing"
)

// DecodeSparse never panics, and what it returns encodes and decodes
// back to itself once zeros and repeated indices are left out.
func FuzzSparse(f *testing.F) {
	f.Add("3:0.5 10:-2")
	f.Add("1:1 1:2 x:y 4294967296:1 5:NaN")
	f.Fuzz(func(t *testing.T, s string) {
		idx, vals := DecodeSparse(s)
		var ki []uint32
		var kv []float32
		seen := map[uint32]bool{}
		for i, x := range idx {
			if seen[x] || vals[i] != vals[i] || vals[i]-vals[i] != 0 {
				continue // repeated, NaN or infinite
			}
			seen[x] = true
			if vals[i] != 0 {
				ki, kv = append(ki, x), append(kv, vals[i])
			}
		}
		enc, err := EncodeSparse(ki, kv)
		if err != nil {
			if len(ki) > MaxSparseEntries {
				return
			}
			t.Fatalf("EncodeSparse(%v, %v): %v", ki, kv, err)
		}
		gi, gv := DecodeSparse(enc)
		if !slices.Equal(gi, ki) || !slices.Equal(gv, kv) {
			t.Fatalf("%q: encoded %v %v as %q, decoded %v %v", s, ki, kv, enc, gi, gv)
		}
	})
}

// ParseID never panics on what a client sends as an id.
func FuzzParseID(f *testing.F) {
	f.Add("42")
	f.Add("doc-7")
	f.Add("")
	f.Fuzz(func(t *testing.T, s string) { _, _, _ = ParseID(s) })
}
