package engine

import (
	"errors"
	"slices"
	"testing"
)

func TestTypedMetadataFilters(t *testing.T) {
	for _, exactLimit := range []int{1 << 20, 0} { // postings path, then graph path
		e, err := Open(t.TempDir(), testConfig())
		if err != nil {
			t.Fatal(err)
		}
		e.SetExactFilterLimit(exactLimit)
		vec := func(i int) []float32 {
			v := make([]float32, testConfig().Dim)
			v[0], v[i%len(v)] = 1, float32(i)
			return v
		}
		docs := map[uint64]map[string]string{
			1: {"tags": EncodeList([]string{"go", "db"}), "n": EncodeNumber(5), "pub": EncodeBool(true)},
			2: {"tags": EncodeList([]string{"py"}), "n": EncodeNumber(12.5), "pub": EncodeBool(false)},
			3: {"tags": EncodeList(nil), "n": "7"}, // a plain string number still compares
			4: {"title": "untyped"},
		}
		for id, md := range docs {
			if err := e.Insert(id, vec(int(id)), md); err != nil {
				t.Fatal(err)
			}
		}
		ids := func(fs ...Filter) []uint64 {
			t.Helper()
			res, err := e.Search(vec(1), 10, 0, fs)
			if err != nil {
				t.Fatal(err)
			}
			var out []uint64
			for _, r := range res {
				out = append(out, r.ID)
			}
			slices.Sort(out)
			return out
		}
		for _, c := range []struct {
			name string
			f    Filter
			want []uint64
		}{
			{"list eq", Eq("tags", "db"), []uint64{1}},
			{"list in", Filter{Key: "tags", Op: OpIn, Values: []string{"py", "go"}}, []uint64{1, 2}},
			{"list ne", Filter{Key: "tags", Op: OpNe, Values: []string{"go"}}, []uint64{2, 3, 4}},
			{"list not_in", Filter{Key: "tags", Op: OpNotIn, Values: []string{"go", "py"}}, []uint64{3, 4}},
			{"number eq", Eq("n", "5"), []uint64{1}},
			{"number gte", Filter{Key: "n", Op: OpGte, Values: []string{"7"}}, []uint64{2, 3}},
			{"bool eq", Eq("pub", "true"), []uint64{1}},
			{"exists", Filter{Key: "pub", Op: OpExists}, []uint64{1, 2}},
		} {
			if got := ids(c.f); !slices.Equal(got, c.want) {
				t.Errorf("exact limit %d, %s: got %v, want %v", exactLimit, c.name, got, c.want)
			}
		}
		// Replacing metadata drops the old list items from the index.
		if err := e.UpdateMetadata(1, map[string]string{"tags": EncodeList([]string{"rust"})}); err != nil {
			t.Fatal(err)
		}
		if got := ids(Eq("tags", "go")); len(got) != 0 {
			t.Errorf("exact limit %d: stale list item still matches %v", exactLimit, got)
		}
		e.Close()
	}
}

func TestBadTypedMetadataRefused(t *testing.T) {
	e, err := Open(t.TempDir(), testConfig())
	if err != nil {
		t.Fatal(err)
	}
	defer e.Close()
	v := make([]float32, testConfig().Dim)
	v[0] = 1
	for _, bad := range []string{typedMark + "nNaN", typedMark + "bmaybe", typedMark + "x", typedMark, typedMark + "l" + "a" + typedMark} {
		if err := e.Insert(1, v, map[string]string{"k": bad}); !errors.Is(err, ErrBadMetadata) {
			t.Errorf("%q: got %v, want ErrBadMetadata", bad, err)
		}
	}
}

func TestDecodeRoundTrip(t *testing.T) {
	if k, s, _ := Decode(EncodeNumber(3)); k != KindNumber || s != "3" {
		t.Fatalf("number: %v %q", k, s)
	}
	if k, _, items := Decode(EncodeList([]string{"a", "b"})); k != KindList || !slices.Equal(items, []string{"a", "b"}) {
		t.Fatalf("list: %v %v", k, items)
	}
	if k, _, items := Decode(EncodeList(nil)); k != KindList || len(items) != 0 {
		t.Fatalf("empty list: %v %v", k, items)
	}
	if k, s, _ := Decode("plain"); k != KindString || s != "plain" {
		t.Fatalf("plain: %v %q", k, s)
	}
}

// TestDecodeUnknownType checks a type letter this version doesn't know
// reads as the raw string, not as a list.
func TestDecodeUnknownType(t *testing.T) {
	v := typedMark + "zfuture"
	if k, text, items := Decode(v); k != KindString || text != v || items != nil {
		t.Fatalf("Decode(%q) = %v, %q, %v; want the raw string", v, k, text, items)
	}
}
