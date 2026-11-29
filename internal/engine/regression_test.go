package engine

import (
	"context"
	"fmt"
	"math/rand/v2"
	"slices"
	"strings"
	"testing"
)

// Regression guards for search quality through the whole engine: filtered
// and named-vector searches must keep finding what an exact scan finds.
// The same corpus backs the benchmarks below, so a slowdown in these
// paths shows in `go test -bench . ./internal/engine`.

const (
	corpusSize = 4000
	corpusDim  = 16
)

type corpus struct {
	e       *Engine
	vecs    [][]float32
	named   [][]float32
	year    []int // i % 50
	cat     []int // i % 10
	queries [][]float32
}

func randVec(r *rand.Rand, dim int) []float32 {
	v := make([]float32, dim)
	for i := range v {
		v[i] = r.Float32()
	}
	return v
}

var words = func() []string {
	w := make([]string, 200)
	for i := range w {
		w[i] = fmt.Sprintf("w%d", i)
	}
	return w
}()

func buildCorpus(tb testing.TB) *corpus {
	tb.Helper()
	cfg := testConfig()
	cfg.Dim = corpusDim
	dir := tb.TempDir()
	e, err := Open(dir, cfg)
	if err != nil {
		tb.Fatal(err)
	}

	r := rand.New(rand.NewPCG(1, 2))
	c := &corpus{}
	items := make([]InsertItem, corpusSize)
	for i := range items {
		v, nv := randVec(r, corpusDim), randVec(r, 8)
		c.vecs, c.named = append(c.vecs, v), append(c.named, nv)
		c.year, c.cat = append(c.year, i%50), append(c.cat, i%10)

		text := make([]string, 20)
		for j := range text {
			text[j] = words[r.IntN(len(words))]
		}
		idx := map[uint32]bool{}
		for len(idx) < 10 {
			idx[uint32(r.IntN(1000))] = true
		}
		var si []uint32
		var sv []float32
		for k := range idx {
			si, sv = append(si, k), append(sv, r.Float32())
		}
		slices.Sort(si)
		sparse, err := EncodeSparse(si, sv)
		if err != nil {
			tb.Fatal(err)
		}
		named, err := EncodeNamed("title", nv)
		if err != nil {
			tb.Fatal(err)
		}
		items[i] = InsertItem{ID: uint64(i + 1), Vector: v, Metadata: map[string]string{
			"year":                EncodeNumber(float64(c.year[i])),
			"cat":                 fmt.Sprint(c.cat[i]),
			TextKey:               strings.Join(text, " "),
			SparseKey:             sparse,
			NamedPrefix + "title": named,
		}}
	}
	if err := e.InsertBatch(items); err != nil {
		tb.Fatal(err)
	}
	// Reopen, so searches run on what Open rebuilds: the range index's
	// sorted values (writes alone leave 50 values pending) and the named
	// graphs.
	if err := e.Close(); err != nil {
		tb.Fatal(err)
	}
	if c.e, err = Open(dir, cfg); err != nil {
		tb.Fatal(err)
	}
	tb.Cleanup(func() { c.e.Close() })
	for range 50 {
		c.queries = append(c.queries, randVec(r, corpusDim))
	}
	return c
}

func l2(a, b []float32) float32 {
	var s float32
	for i := range a {
		d := a[i] - b[i]
		s += d * d
	}
	return s
}

// exact is the true top k ids among vecs that allow accepts.
func exact(vecs [][]float32, q []float32, k int, allow func(i int) bool) []uint64 {
	var ids []int
	for i := range vecs {
		if allow(i) {
			ids = append(ids, i)
		}
	}
	slices.SortFunc(ids, func(a, b int) int {
		da, db := l2(vecs[a], q), l2(vecs[b], q)
		if da < db {
			return -1
		}
		if da > db {
			return 1
		}
		return a - b
	})
	out := make([]uint64, 0, k)
	for _, i := range ids[:min(k, len(ids))] {
		out = append(out, uint64(i+1))
	}
	return out
}

func recall(got []Result, want []uint64) float64 {
	if len(want) == 0 {
		return 1
	}
	hit := 0
	for _, r := range got {
		if slices.Contains(want, r.ID) {
			hit++
		}
	}
	return float64(hit) / float64(len(want))
}

var filterCases = []struct {
	name    string
	filters []Filter
	allow   func(c *corpus, i int) bool
}{
	{"none", nil, func(*corpus, int) bool { return true }},
	{"eq 10%", []Filter{Eq("cat", "3")}, func(c *corpus, i int) bool { return c.cat[i] == 3 }},
	{"in 20%", []Filter{{Key: "cat", Op: OpIn, Values: []string{"1", "2"}}}, func(c *corpus, i int) bool { return c.cat[i] == 1 || c.cat[i] == 2 }},
	{"range 4%", []Filter{{Key: "year", Op: OpLt, Values: []string{"2"}}}, func(c *corpus, i int) bool { return c.year[i] < 2 }},
	{"range 10%", []Filter{{Key: "year", Op: OpGte, Values: []string{"45"}}}, func(c *corpus, i int) bool { return c.year[i] >= 45 }},
	{"range 90%", []Filter{{Key: "year", Op: OpGte, Values: []string{"5"}}}, func(c *corpus, i int) bool { return c.year[i] >= 5 }},
	{"eq and range", []Filter{Eq("cat", "3"), {Key: "year", Op: OpGte, Values: []string{"25"}}}, func(c *corpus, i int) bool { return c.cat[i] == 3 && c.year[i] >= 25 }},
	{"exists", []Filter{{Key: "year", Op: OpExists}}, func(*corpus, int) bool { return true }},
}

func TestFilteredSearchRecall(t *testing.T) {
	c := buildCorpus(t)
	for _, tc := range filterCases {
		t.Run(tc.name, func(t *testing.T) {
			var sum float64
			for _, q := range c.queries {
				got, err := c.e.Search(q, 10, 64, tc.filters)
				if err != nil {
					t.Fatal(err)
				}
				for _, r := range got {
					if !tc.allow(c, int(r.ID-1)) {
						t.Fatalf("id %d doesn't match the filter", r.ID)
					}
				}
				sum += recall(got, exact(c.vecs, q, 10, func(i int) bool { return tc.allow(c, i) }))
			}
			avg := sum / float64(len(c.queries))
			t.Logf("recall@10 %.3f", avg)
			if avg < 0.95 {
				t.Fatalf("recall@10 = %.3f, want >= 0.95", avg)
			}
		})
	}
}

func TestNamedSearchRecall(t *testing.T) {
	c := buildCorpus(t)
	r := rand.New(rand.NewPCG(3, 4))
	var sum float64
	for range 50 {
		q := randVec(r, 8)
		got, err := c.e.SearchNamedContext(context.Background(), "title", q, 10, 64, nil)
		if err != nil {
			t.Fatal(err)
		}
		sum += recall(got, exact(c.named, q, 10, func(int) bool { return true }))
	}
	avg := sum / 50
	t.Logf("named recall@10 %.3f", avg)
	if avg < 0.95 {
		t.Fatalf("named recall@10 = %.3f, want >= 0.95", avg)
	}
}

func BenchmarkFilteredSearch(b *testing.B) {
	c := buildCorpus(b)
	for _, tc := range filterCases {
		b.Run(tc.name, func(b *testing.B) {
			for i := 0; b.Loop(); i++ {
				if _, err := c.e.Search(c.queries[i%len(c.queries)], 10, 64, tc.filters); err != nil {
					b.Fatal(err)
				}
			}
		})
	}
}

func BenchmarkSearchKinds(b *testing.B) {
	c := buildCorpus(b)
	ctx := context.Background()
	b.Run("text", func(b *testing.B) {
		for i := 0; b.Loop(); i++ {
			if _, err := c.e.SearchText(words[i%len(words)]+" "+words[(i*7)%len(words)], 10, nil, nil); err != nil {
				b.Fatal(err)
			}
		}
	})
	b.Run("sparse", func(b *testing.B) {
		for i := 0; b.Loop(); i++ {
			if _, err := c.e.SearchSparse([]uint32{uint32(i % 500), uint32(500 + i%500)}, []float32{1, 0.5}, 10, nil); err != nil {
				b.Fatal(err)
			}
		}
	})
	b.Run("named", func(b *testing.B) {
		for i := 0; b.Loop(); i++ {
			if _, err := c.e.SearchNamedContext(ctx, "title", c.queries[i%len(c.queries)][:8], 10, 64, nil); err != nil {
				b.Fatal(err)
			}
		}
	})
}
