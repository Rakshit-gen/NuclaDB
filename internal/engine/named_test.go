package engine

import (
	"context"
	"errors"
	"slices"
	"strings"
	"testing"

	"github.com/Rakshit-gen/nucladb/internal/index/hnsw"
)

func TestNamedVectors(t *testing.T) {
	dir := t.TempDir()
	e, err := Open(dir, testConfig())
	if err != nil {
		t.Fatal(err)
	}
	main := func(i float32) []float32 { return []float32{i, 1, 0, 0, 0, 0, 0, 0} }
	withTitle := func(md map[string]string, v ...float32) map[string]string {
		s, err := EncodeNamed("title", v)
		if err != nil {
			t.Fatal(err)
		}
		return withKey(md, NamedPrefix+"title", s)
	}
	for i, v := range [][]float32{{1, 0}, {0, 1}, {0.7, 0.7}} {
		if err := e.Insert(uint64(i+1), main(float32(i)), withTitle(map[string]string{"n": EncodeNumber(float64(i))}, v...)); err != nil {
			t.Fatal(err)
		}
	}
	if err := e.Insert(4, main(9), nil); err != nil { // no named vector
		t.Fatal(err)
	}
	ids := func(rs []Result) (out []uint64) {
		for _, r := range rs {
			out = append(out, r.ID)
		}
		return out
	}
	search := func(e *Engine, q []float32, filters ...Filter) []uint64 {
		t.Helper()
		rs, err := e.SearchNamedContext(context.Background(), "title", q, 10, 0, filters)
		if err != nil {
			t.Fatal(err)
		}
		return ids(rs)
	}
	if got := search(e, []float32{0, 1}); !slices.Equal(got, []uint64{2, 3, 1}) {
		t.Fatalf("named search = %v", got)
	}
	if got := search(e, []float32{0, 1}, Filter{Key: "n", Op: OpLt, Values: []string{"1"}}); !slices.Equal(got, []uint64{1}) {
		t.Fatalf("filtered named search = %v", got)
	}

	// Sizes: fixed by the first vector, per record and per batch.
	if err := e.Insert(5, main(5), withTitle(nil, 1, 2, 3)); !errors.Is(err, ErrBadNamedVector) {
		t.Fatalf("wrong size: %v", err)
	}
	b1, _ := EncodeNamed("body", []float32{1})
	b2, _ := EncodeNamed("body", []float32{1, 2})
	err = e.InsertBatch([]InsertItem{
		{ID: 6, Vector: main(6), Metadata: map[string]string{NamedPrefix + "body": b1}},
		{ID: 7, Vector: main(7), Metadata: map[string]string{NamedPrefix + "body": b2}},
	})
	if !errors.Is(err, ErrBadNamedVector) {
		t.Fatalf("mixed sizes in a batch: %v", err)
	}
	if _, err := e.SearchNamedContext(context.Background(), "nope", []float32{1}, 1, 0, nil); !errors.Is(err, ErrBadNamedVector) {
		t.Fatalf("unknown name: %v", err)
	}
	// A big named vector doesn't count toward the 16 KiB metadata limit.
	big := make([]float32, 3000)
	big[0] = 1
	bs, _ := EncodeNamed("big", big)
	if err := e.Insert(8, main(8), map[string]string{NamedPrefix + "big": bs}); err != nil {
		t.Fatalf("12 KB named vector: %v", err)
	}

	// Replacing metadata keeps it; deleting and replacing the record drop it.
	if err := e.UpdateMetadata(1, map[string]string{"n": EncodeNumber(7)}); err != nil {
		t.Fatal(err)
	}
	if err := e.Delete(2); err != nil {
		t.Fatal(err)
	}
	if err := e.Insert(3, main(3), nil); err != nil {
		t.Fatal(err)
	}
	if got := search(e, []float32{0, 1}); !slices.Equal(got, []uint64{1}) {
		t.Fatalf("after update, delete and replace = %v", got)
	}

	// Reopen: rebuilt from what was stored.
	if err := e.Snapshot(); err != nil {
		t.Fatal(err)
	}
	if err := e.Insert(9, main(9), withTitle(nil, 0, 1)); err != nil { // after the snapshot: replayed
		t.Fatal(err)
	}
	e.Close()
	e, err = Open(dir, testConfig())
	if err != nil {
		t.Fatal(err)
	}
	defer e.Close()
	if got := search(e, []float32{0, 1}); !slices.Equal(got, []uint64{9, 1}) {
		t.Fatalf("after reopen = %v", got)
	}
	if got := e.NamedVectors(); got["title"] != 2 || got["big"] != 3000 {
		t.Fatalf("NamedVectors = %v", got)
	}
}

// Once every vector under a name is deleted, a new size is accepted, as
// it would be after a restart rebuilds the graphs.
func TestEmptyNameTakesANewSize(t *testing.T) {
	e, err := Open(t.TempDir(), testConfig())
	if err != nil {
		t.Fatal(err)
	}
	defer e.Close()
	title := func(v ...float32) map[string]string {
		s, err := EncodeNamed("title", v)
		if err != nil {
			t.Fatal(err)
		}
		return map[string]string{NamedPrefix + "title": s}
	}
	main := []float32{1, 0, 0, 0, 0, 0, 0, 0}
	if err := e.Insert(1, main, title(1, 2)); err != nil {
		t.Fatal(err)
	}
	if err := e.Insert(2, main, title(1, 2, 3)); !errors.Is(err, ErrBadNamedVector) {
		t.Fatalf("wrong size while the name is in use: %v", err)
	}
	if err := e.Delete(1); err != nil {
		t.Fatal(err)
	}
	if err := e.Insert(2, main, title(1, 2, 3)); err != nil {
		t.Fatalf("new size after the name emptied: %v", err)
	}
	if got := e.NamedVectors()["title"]; got != 3 {
		t.Fatalf("title size %d, want 3", got)
	}
}

// A cosine tenant refuses an all-zero named vector, as it does a main one.
func TestZeroNamedVectorInCosineTenant(t *testing.T) {
	cfg := testConfig()
	cfg.Metric = hnsw.Cosine()
	e, err := Open(t.TempDir(), cfg)
	if err != nil {
		t.Fatal(err)
	}
	defer e.Close()
	s, err := EncodeNamed("title", []float32{0, 0, 0})
	if err != nil {
		t.Fatal(err)
	}
	main := []float32{1, 0, 0, 0, 0, 0, 0, 0}
	if err := e.Insert(1, main, map[string]string{NamedPrefix + "title": s}); !errors.Is(err, ErrZeroVector) {
		t.Fatalf("zero named vector: %v", err)
	}
}

// Replacing metadata keeps the text, and the kept text counts toward the
// limit, so the result can't be bigger than an insert would allow.
func TestUpdateMetadataCountsKeptText(t *testing.T) {
	e, err := Open(t.TempDir(), testConfig())
	if err != nil {
		t.Fatal(err)
	}
	defer e.Close()
	big := strings.Repeat("a", MaxMetadataBytes*3/4)
	if err := e.Insert(1, make([]float32, 8), WithText(nil, big, "")); err != nil {
		t.Fatal(err)
	}
	if err := e.UpdateMetadata(1, map[string]string{"note": big}); !errors.Is(err, ErrMetadataTooLarge) {
		t.Fatalf("update past the limit with the kept text: %v", err)
	}
	if err := e.UpdateMetadata(1, map[string]string{"note": "short"}); err != nil {
		t.Fatal(err)
	}
}
