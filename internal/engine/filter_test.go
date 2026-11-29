package engine

import (
	"errors"
	"fmt"
	"math/rand"
	"sort"
	"strconv"
	"testing"

	"github.com/Rakshit-gen/nucladb/internal/index/hnsw"
)

// A filter that matches a handful of vectors out of thousands used to come
// back short: the post-filter only saw the graph's top few hundred
// candidates, and the rare matches were rarely among them.
func TestSelectiveFilterReturnsExactTopK(t *testing.T) {
	e, err := Open(t.TempDir(), testConfig())
	if err != nil {
		t.Fatal(err)
	}
	defer e.Close()

	rng := rand.New(rand.NewSource(7))
	vecs := map[uint64][]float32{}
	var rare []uint64
	var items []InsertItem
	for i := uint64(0); i < 3000; i++ {
		v := make([]float32, 8)
		for j := range v {
			v[j] = rng.Float32()
		}
		md := map[string]string{"kind": "common"}
		if i%500 == 3 {
			md["kind"] = "rare"
			rare = append(rare, i)
		}
		vecs[i] = v
		items = append(items, InsertItem{ID: i, Vector: v, Metadata: md})
	}
	if err := e.InsertBatch(items); err != nil {
		t.Fatal(err)
	}
	if err := e.Delete(rare[0]); err != nil {
		t.Fatal(err)
	}

	query := make([]float32, 8)
	res, err := e.Search(query, 5, 10, []Filter{Eq("kind", "rare")})
	if err != nil {
		t.Fatal(err)
	}

	want := append([]uint64(nil), rare[1:]...)
	l2 := hnsw.L2()
	sort.Slice(want, func(a, b int) bool {
		return l2.Distance(query, vecs[want[a]]) < l2.Distance(query, vecs[want[b]])
	})
	if len(res) != len(want) {
		t.Fatalf("got %d results, want all %d live rare vectors: %+v", len(res), len(want), res)
	}
	for i, r := range res {
		if r.ID != want[i] || r.Metadata["kind"] != "rare" {
			t.Fatalf("result %d = %+v, want id %d", i, r, want[i])
		}
	}

	none, err := e.Search(query, 5, 10, []Filter{Eq("kind", "missing")})
	if err != nil || len(none) != 0 {
		t.Fatalf("filter with no matches: %+v, %v", none, err)
	}
}

func TestInFilterDuplicateValuesDoNotDuplicateResults(t *testing.T) {
	e, err := Open(t.TempDir(), testConfig())
	if err != nil {
		t.Fatal(err)
	}
	defer e.Close()
	if err := e.Insert(1, make([]float32, 8), map[string]string{"team": "search"}); err != nil {
		t.Fatal(err)
	}
	got, err := e.Search(make([]float32, 8), 2, 10, []Filter{{Key: "team", Op: OpIn, Values: []string{"search", "search"}}})
	if err != nil {
		t.Fatal(err)
	}
	if len(got) != 1 || got[0].ID != 1 {
		t.Fatalf("results = %+v, want id 1 exactly once", got)
	}
}

// With the up-front exact scan turned off, a rare filter goes through the
// graph path. It must still come back with every match, not a short list.
func TestBroadPathFallsBackToExactScan(t *testing.T) {
	e, err := Open(t.TempDir(), testConfig())
	if err != nil {
		t.Fatal(err)
	}
	defer e.Close()
	e.SetExactFilterLimit(0)

	rng := rand.New(rand.NewSource(3))
	var items []InsertItem
	want := map[uint64]bool{}
	for i := uint64(0); i < 3000; i++ {
		v := make([]float32, 8)
		for j := range v {
			v[j] = rng.Float32()
		}
		md := map[string]string{"kind": "common"}
		if i%500 == 7 {
			md["kind"] = "rare"
			want[i] = true
		}
		items = append(items, InsertItem{ID: i, Vector: v, Metadata: md})
	}
	if err := e.InsertBatch(items); err != nil {
		t.Fatal(err)
	}
	res, err := e.Search(make([]float32, 8), len(want), 10, []Filter{Eq("kind", "rare")})
	if err != nil {
		t.Fatal(err)
	}
	if len(res) != len(want) {
		t.Fatalf("got %d results, want all %d rare vectors", len(res), len(want))
	}
	for _, r := range res {
		if !want[r.ID] {
			t.Fatalf("result %d doesn't match the filter", r.ID)
		}
	}
}

func TestFilterOps(t *testing.T) {
	e, err := Open(t.TempDir(), testConfig())
	if err != nil {
		t.Fatal(err)
	}
	defer e.Close()
	// id i has price i and tier a/b/c; id 0 has no metadata at all.
	tiers := []string{"a", "b", "c"}
	for i := uint64(0); i < 30; i++ {
		v := make([]float32, 8)
		v[i%8] = float32(i + 1)
		var md map[string]string
		if i > 0 {
			md = map[string]string{"price": strconv.Itoa(int(i)), "tier": tiers[i%3]}
		}
		if err := e.Insert(i, v, md); err != nil {
			t.Fatal(err)
		}
	}
	count := func(fs ...Filter) int {
		t.Helper()
		res, err := e.Search(make([]float32, 8), 100, 0, fs)
		if err != nil {
			t.Fatal(err)
		}
		return len(res)
	}
	cases := []struct {
		name string
		f    []Filter
		want int
	}{
		{"eq", []Filter{Eq("tier", "a")}, 9},
		{"ne", []Filter{{Key: "tier", Op: OpNe, Values: []string{"a"}}}, 21}, // includes id 0
		{"in", []Filter{{Key: "tier", Op: OpIn, Values: []string{"a", "b"}}}, 19},
		{"not_in", []Filter{{Key: "tier", Op: OpNotIn, Values: []string{"a", "b"}}}, 11},
		{"gt", []Filter{{Key: "price", Op: OpGt, Values: []string{"20"}}}, 9},
		{"gte", []Filter{{Key: "price", Op: OpGte, Values: []string{"20"}}}, 10},
		{"lt", []Filter{{Key: "price", Op: OpLt, Values: []string{"5"}}}, 4},
		{"lte", []Filter{{Key: "price", Op: OpLte, Values: []string{"5"}}}, 5},
		{"exists", []Filter{{Key: "price", Op: OpExists}}, 29},
		{"range and eq", []Filter{
			{Key: "price", Op: OpGte, Values: []string{"10"}},
			{Key: "price", Op: OpLt, Values: []string{"20"}},
			Eq("tier", "b"),
		}, 4}, // prices 10, 13, 16, 19
	}
	for _, c := range cases {
		if got := count(c.f...); got != c.want {
			t.Errorf("%s: %d matches, want %d", c.name, got, c.want)
		}
	}
	if _, err := e.Search(make([]float32, 8), 1, 0, []Filter{{Key: "price", Op: OpGt, Values: []string{"cheap"}}}); !errors.Is(err, ErrBadFilter) {
		t.Fatalf("non-numeric gt: got %v, want ErrBadFilter", err)
	}
	if _, err := e.Search(make([]float32, 8), 1, 0, []Filter{{Key: "tier", Op: OpIn, Values: make([]string, MaxFilterValues+1)}}); !errors.Is(err, ErrBadFilter) {
		t.Fatalf("too many in values: got %v, want ErrBadFilter", err)
	}
	if _, err := e.Search(make([]float32, 8), 1, 0, make([]Filter, MaxFilters+1)); !errors.Is(err, ErrBadFilter) {
		t.Fatalf("too many filters: got %v, want ErrBadFilter", err)
	}
}

// A filter broader than the exact-scan limit and clustered away from the
// query used to lose recall: the overfetch stopped at the first top-k
// matches it found, and a higher ef made that worse. Here the tagged
// vectors are 4 of 64 clusters, the queries come from the others, and
// recall is checked at several ef values against brute force.
func TestFilterClusteredAwayFromQueryKeepsRecall(t *testing.T) {
	for _, sq := range []bool{false, true} {
		t.Run("sq="+strconv.FormatBool(sq), func(t *testing.T) { testFilterClustered(t, sq) })
	}
}

func testFilterClustered(t *testing.T, sq bool) {
	const n, dim, nc = 30000, 32, 64
	rng := rand.New(rand.NewSource(7))
	centers := make([][]float32, nc)
	for i := range centers {
		centers[i] = make([]float32, dim)
		for j := range centers[i] {
			centers[i][j] = float32(rng.NormFloat64())
		}
	}
	point := func(c int) []float32 {
		v := make([]float32, dim)
		for j := range v {
			v[j] = centers[c][j] + float32(rng.NormFloat64())*0.4
		}
		return v
	}
	e, err := Open(t.TempDir(), hnsw.Config{Dim: dim, M: 8, EfConstruction: 100, Metric: hnsw.L2(), Seed: 1, SQ: sq})
	if err != nil {
		t.Fatal(err)
	}
	defer e.Close()
	e.SetExactFilterLimit(50) // force the graph path
	vecs := map[uint64][]float32{}
	var items []InsertItem
	for i := 1; i <= n; i++ {
		c := rng.Intn(nc)
		v := point(c)
		var md map[string]string
		if c < 4 {
			md = map[string]string{"tag": "y"}
			vecs[uint64(i)] = v
		}
		items = append(items, InsertItem{ID: uint64(i), Vector: v, Metadata: md})
	}
	if err := e.InsertBatch(items); err != nil {
		t.Fatal(err)
	}
	l2 := func(a, b []float32) (d float32) {
		for i := range a {
			d += (a[i] - b[i]) * (a[i] - b[i])
		}
		return d
	}
	for _, ef := range []int{0, 100, 500} {
		hits := 0
		for q := 0; q < 30; q++ {
			query := point(4 + rng.Intn(nc-4))
			var ids []uint64
			for id := range vecs {
				ids = append(ids, id)
			}
			sort.Slice(ids, func(a, b int) bool { return l2(query, vecs[ids[a]]) < l2(query, vecs[ids[b]]) })
			want := map[uint64]bool{}
			for _, id := range ids[:10] {
				want[id] = true
			}
			res, err := e.Search(query, 10, ef, []Filter{Eq("tag", "y")})
			if err != nil {
				t.Fatal(err)
			}
			for _, r := range res {
				if want[r.ID] {
					hits++
				}
			}
		}
		if recall := float64(hits) / 300; recall < 0.98 {
			t.Errorf("ef=%d: recall %.3f, want >= 0.98", ef, recall)
		}
	}
}

// TestDeleteAndListMatching checks filtered listing pages in id order and
// that a delete by filter removes exactly the matches and survives a
// restart.
func TestDeleteAndListMatching(t *testing.T) {
	dir := t.TempDir()
	e, err := Open(dir, testConfig())
	if err != nil {
		t.Fatal(err)
	}
	for id := uint64(1); id <= 20; id++ {
		v := make([]float32, 8)
		v[id%8] = float32(id)
		team := "search"
		if id%2 == 0 {
			team = "ads"
		}
		if err := e.Insert(id, v, map[string]string{"team": team, "n": fmt.Sprint(id)}); err != nil {
			t.Fatal(err)
		}
	}

	// Range filter, through the numeric index. Two pages of 3, then the rest.
	gt := []Filter{{Key: "n", Op: OpGt, Values: []string{"12"}}}
	var got []uint64
	start := uint64(0)
	for {
		ids, more, err := e.ListMatching(start, 3, gt)
		if err != nil {
			t.Fatal(err)
		}
		got = append(got, ids...)
		if !more {
			break
		}
		start = ids[len(ids)-1] + 1
	}
	if fmt.Sprint(got) != "[13 14 15 16 17 18 19 20]" {
		t.Fatalf("list n>12: %v", got)
	}

	if _, err := e.DeleteMatching(nil); !errors.Is(err, ErrBadFilter) {
		t.Fatalf("delete with no filter: %v, want ErrBadFilter", err)
	}
	n, err := e.DeleteMatching([]Filter{{Key: "team", Op: OpEq, Values: []string{"ads"}}})
	if err != nil || n != 10 {
		t.Fatalf("delete team=ads: %d, %v", n, err)
	}
	if n, err := e.DeleteMatching([]Filter{{Key: "team", Op: OpEq, Values: []string{"ads"}}}); err != nil || n != 0 {
		t.Fatalf("second delete: %d, %v", n, err)
	}
	if err := e.Close(); err != nil {
		t.Fatal(err)
	}

	e, err = Open(dir, testConfig())
	if err != nil {
		t.Fatal(err)
	}
	defer e.Close()
	if e.Len() != 10 {
		t.Fatalf("after restart: %d vectors, want 10", e.Len())
	}
	ids, _, err := e.ListMatching(0, 100, []Filter{{Key: "team", Op: OpEq, Values: []string{"ads"}}})
	if err != nil || len(ids) != 0 {
		t.Fatalf("ads left after restart: %v, %v", ids, err)
	}
	res, err := e.Search(make([]float32, 8), 20, 0, nil)
	if err != nil || len(res) != 10 {
		t.Fatalf("search after restart: %d results, %v", len(res), err)
	}
	for _, r := range res {
		if r.ID%2 == 0 {
			t.Fatalf("deleted id %d still searchable", r.ID)
		}
	}
}
