package engine

import (
	"errors"
	"testing"
)

func TestTextAndSparseSearch(t *testing.T) {
	dir := t.TempDir()
	e, err := Open(dir, testConfig())
	if err != nil {
		t.Fatal(err)
	}
	docs := []struct {
		id     uint64
		text   string
		sparse string
		team   string
	}{
		{1, "Raft leader election and log replication", "3:1 9:0.5", "db"},
		{2, "HNSW graph search with ef tuning", "9:2", "search"},
		{3, "The raft paper: raft raft consensus", "3:0.2", "db"},
		{4, "Cooking pasta at home", "", "food"},
	}
	for _, d := range docs {
		v := make([]float32, 8)
		v[d.id] = 1
		md := WithText(map[string]string{"team": d.team}, d.text, d.sparse)
		if err := e.Insert(d.id, v, md); err != nil {
			t.Fatal(err)
		}
	}
	ids := func(rs []Result) []uint64 {
		out := make([]uint64, len(rs))
		for i, r := range rs {
			out[i] = r.ID
		}
		return out
	}
	check := func(name string, got []uint64, want ...uint64) {
		t.Helper()
		if len(got) != len(want) {
			t.Fatalf("%s: got %v, want %v", name, got, want)
		}
		for i := range got {
			if got[i] != want[i] {
				t.Fatalf("%s: got %v, want %v", name, got, want)
			}
		}
	}

	// Doc 3 says raft three times in a shorter text, so it ranks first.
	rs, err := e.SearchText("RAFT", 10, nil, nil)
	if err != nil {
		t.Fatal(err)
	}
	check("raft", ids(rs), 3, 1)
	if rs[0].Distance >= rs[1].Distance || rs[0].Distance >= 0 {
		t.Fatalf("scores not negated BM25 in order: %v", rs)
	}
	if _, ok := rs[0].Metadata[TextKey]; !ok {
		t.Fatal("engine results should still carry the text for the API to split off")
	}
	rs, _ = e.SearchText("raft", 10, []Filter{{Key: "team", Op: OpEq, Values: []string{"db"}}}, nil)
	check("raft team=db", ids(rs), 3, 1)
	rs, _ = e.SearchText("graph pasta", 10, nil, nil)
	check("graph pasta", ids(rs), 4, 2) // equal counts; the shorter text wins
	rs, _ = e.SearchText("nothing matches", 10, nil, nil)
	check("no match", ids(rs))

	rs, err = e.SearchSparse([]uint32{9, 3}, []float32{1, 1}, 10, nil)
	if err != nil {
		t.Fatal(err)
	}
	check("sparse", ids(rs), 2, 1, 3) // 2, 1.5, 0.2
	if _, err := e.SearchSparse([]uint32{1, 1}, []float32{1, 2}, 10, nil); !errors.Is(err, ErrBadSparse) {
		t.Fatalf("duplicate index: %v, want ErrBadSparse", err)
	}

	// Replacing metadata keeps the text; deleting drops it from the index.
	if err := e.UpdateMetadata(3, map[string]string{"team": "other"}); err != nil {
		t.Fatal(err)
	}
	rs, _ = e.SearchText("raft", 10, []Filter{{Key: "team", Op: OpEq, Values: []string{"other"}}}, nil)
	check("after metadata update", ids(rs), 3)
	if err := e.Delete(1); err != nil {
		t.Fatal(err)
	}
	rs, _ = e.SearchText("raft", 10, nil, nil)
	check("after delete", ids(rs), 3)
	if err := e.Close(); err != nil {
		t.Fatal(err)
	}

	// The indexes come back from the log on restart.
	e, err = Open(dir, testConfig())
	if err != nil {
		t.Fatal(err)
	}
	defer e.Close()
	rs, _ = e.SearchText("raft", 10, nil, nil)
	check("after restart", ids(rs), 3)
	rs, _ = e.SearchSparse([]uint32{9}, []float32{1}, 10, nil)
	check("sparse after restart", ids(rs), 2)

	// Text and sparse never reach filter postings or the API's metadata.
	if _, md := ExternalID(3, rs[0].Metadata); len(md) != 1 {
		t.Fatalf("ExternalID kept reserved keys: %v", md)
	}
	e.metaMu.RLock()
	for k := range e.filters.postings {
		if len(k) > 0 && k[0] == typedMark[0] && (k[:len(TextKey)] == TextKey || k[:len(SparseKey)] == SparseKey) {
			t.Errorf("posting for reserved key %q", k)
		}
	}
	e.metaMu.RUnlock()
}

func TestSparseEncoding(t *testing.T) {
	s, err := EncodeSparse([]uint32{7, 2, 5}, []float32{0.5, 0, -1.25})
	if err != nil || s != "7:0.5 5:-1.25" {
		t.Fatalf("encode: %q, %v", s, err)
	}
	idx, vals := DecodeSparse(s)
	if len(idx) != 2 || idx[1] != 5 || vals[1] != -1.25 {
		t.Fatalf("decode: %v %v", idx, vals)
	}
	if _, err := EncodeSparse([]uint32{1}, nil); !errors.Is(err, ErrBadSparse) {
		t.Fatalf("length mismatch: %v", err)
	}
}

// A sparse vector at the entry limit fits, even though its stored form is
// larger than the metadata byte limit.
func TestFullSparseVectorFits(t *testing.T) {
	e, err := Open(t.TempDir(), testConfig())
	if err != nil {
		t.Fatal(err)
	}
	defer e.Close()
	idx := make([]uint32, MaxSparseEntries)
	val := make([]float32, MaxSparseEntries)
	for i := range idx {
		idx[i], val[i] = uint32(1_000_000+i), 0.12345678
	}
	sparse, err := EncodeSparse(idx, val)
	if err != nil {
		t.Fatal(err)
	}
	if len(sparse) <= MaxMetadataBytes {
		t.Fatalf("stored form is %d bytes; the test needs one over %d", len(sparse), MaxMetadataBytes)
	}
	if err := e.Insert(1, make([]float32, 8), WithText(nil, "", sparse)); err != nil {
		t.Fatal(err)
	}
}
