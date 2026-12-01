package engine

import (
	"math/rand/v2"
	"slices"
	"strconv"
	"testing"
)

func openTestEngine(t *testing.T, dim int) *Engine {
	t.Helper()
	cfg := testConfig()
	cfg.Dim = dim
	e, err := Open(t.TempDir(), cfg)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { e.Close() })
	return e
}

// The index must give exactly what a scan of every vector gives, through
// inserts, metadata changes and deletes that cross the merge thresholds.
func TestFilterIndexMatchesScan(t *testing.T) {
	e := openTestEngine(t, 2)
	rng := rand.New(rand.NewPCG(1, 2))
	md := func(i int) map[string]string {
		m := map[string]string{"ts": EncodeNumber(float64(rng.IntN(5000)))}
		switch i % 4 {
		case 0:
			m["score"] = strconv.Itoa(rng.IntN(10)) // plain strings read as numbers too
		case 1:
			m["tags"] = EncodeList([]string{strconv.Itoa(rng.IntN(5)), "x"})
		case 2:
			m["ts"] = "not a number"
		}
		return m
	}
	for i := range 3000 {
		if err := e.Insert(uint64(i), []float32{rng.Float32() + 0.1, rng.Float32()}, md(i)); err != nil {
			t.Fatal(err)
		}
	}
	for i := range 1500 { // churn: replace and delete across the thresholds
		id := uint64(rng.IntN(3000))
		if i%3 == 0 {
			if err := e.Delete(id); err != nil && err != ErrNotFound {
				t.Fatal(err)
			}
		} else if err := e.UpdateMetadata(id, md(int(id))); err != nil && err != ErrNotFound {
			t.Fatal(err)
		}
	}
	cases := [][]Filter{
		{{Key: "ts", Op: OpGte, Values: []string{"4990"}}},
		{{Key: "ts", Op: OpLt, Values: []string{"3"}}},
		{{Key: "ts", Op: OpGt, Values: []string{"-1"}}},
		{{Key: "ts", Op: OpLte, Values: []string{"2500.5"}}, {Key: "score", Op: OpExists}},
		{{Key: "score", Op: OpGt, Values: []string{"7"}}},
		{{Key: "tags", Op: OpGte, Values: []string{"3"}}},
		{{Key: "tags", Op: OpIn, Values: []string{"1", "x"}}},
		{{Key: "score", Op: OpExists}},
		{{Key: "missing", Op: OpExists}},
		{{Key: "missing", Op: OpLt, Values: []string{"1"}}},
		{{Key: "ts", Op: OpGt, Values: []string{"inf"}}},
		// An eq, in or exists set sources the candidates, alone or with others.
		{{Key: "tags", Op: OpEq, Values: []string{"x"}}},
		{{Key: "tags", Op: OpIn, Values: []string{"3", "3", "x"}}},
		{{Key: "score", Op: OpEq, Values: []string{"5"}}},
		{{Key: "score", Op: OpExists}, {Key: "score", Op: OpLt, Values: []string{"4"}}},
		{{Key: "tags", Op: OpIn, Values: []string{"1"}}, {Key: "ts", Op: OpLt, Values: []string{"2000"}}},
		{{Key: "tags", Op: OpEq, Values: []string{"2"}}, {Key: "score", Op: OpExists}},
		{{Key: "score", Op: OpEq, Values: []string{"5"}}, {Key: "tags", Op: OpNe, Values: []string{"x"}}},
	}
	for _, filters := range cases {
		got, err := e.Matching(filters)
		if err != nil {
			t.Fatal(err)
		}
		var want []uint64
		e.metaMu.RLock()
		for id, m := range e.metadata {
			if matchesFilters(m, filters) {
				want = append(want, id)
			}
		}
		e.metaMu.RUnlock()
		slices.Sort(want)
		if !slices.Equal(got, want) {
			t.Fatalf("%v: index gave %d ids, scan %d", filters, len(got), len(want))
		}
		// And search agrees: a selective filter goes exact, with no repeats.
		res, err := e.Search([]float32{1, 0}, 10, 64, filters)
		if err != nil {
			t.Fatal(err)
		}
		if len(res) != min(10, len(want)) {
			t.Fatalf("%v: search gave %d, want %d", filters, len(res), min(10, len(want)))
		}
		seen := map[uint64]bool{}
		for _, r := range res {
			if seen[r.ID] || !slices.Contains(want, r.ID) {
				t.Fatalf("%v: bad or repeated result %d", filters, r.ID)
			}
			seen[r.ID] = true
		}
	}
}

func TestRangeFilterSizing(t *testing.T) {
	e := openTestEngine(t, 2)
	for i := range 2000 {
		if err := e.Insert(uint64(i), []float32{1, float32(i)}, map[string]string{"ts": EncodeNumber(float64(i))}); err != nil {
			t.Fatal(err)
		}
	}
	g := e.graph.Load()
	// Selective: sized exactly, scanned exactly.
	ids, pool, ok := e.filterCandidates(g, []Filter{{Key: "ts", Op: OpGte, Values: []string{"1990"}}}, 100)
	if !ok || pool != 10 || len(ids) != 10 {
		t.Fatalf("selective range: ok=%v pool=%d ids=%d", ok, pool, len(ids))
	}
	// Broad: gives up on the binary search's count alone.
	if _, pool, ok := e.filterCandidates(g, []Filter{{Key: "ts", Op: OpGte, Values: []string{"10"}}}, 100); ok || pool != 2000 {
		t.Fatalf("broad range: ok=%v pool=%d", ok, pool)
	}
	// An eq filter's exact size is kept even past the limit.
	if _, pool, _ := e.filterCandidates(g, []Filter{{Key: "ts", Op: OpIn, Values: []string{"1", "2", "3"}}}, 2); pool != 3 {
		t.Fatalf("in pool = %d, want 3", pool)
	}
}
