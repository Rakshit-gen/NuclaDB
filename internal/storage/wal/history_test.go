package wal

import (
	"os"
	"path/filepath"
	"testing"
)

func writeLog(t *testing.T, path string, recs []Record) *Writer {
	t.Helper()
	w, err := OpenWriter(path, 0)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = w.Close() })
	// Mix the three append paths, which must all fold the same way.
	for i, r := range recs {
		switch i % 3 {
		case 0:
			if _, err := w.AppendWithExtra(r.Op, r.ID, r.Vector, r.Extra); err != nil {
				t.Fatal(err)
			}
		case 1:
			if _, err := w.AppendBatch([]Record{r}); err != nil {
				t.Fatal(err)
			}
		case 2:
			r.Seq = uint64(i + 1)
			if err := w.AppendRecords([]Record{r}); err != nil {
				t.Fatal(err)
			}
		}
	}
	return w
}

func TestHistoryMatchesFileAndReplay(t *testing.T) {
	path := filepath.Join(t.TempDir(), "wal")
	recs := []Record{
		{Op: OpInsert, ID: 1, Vector: []float32{1, 2}, Extra: []byte(`{"a":"b"}`)},
		{Op: OpDelete, ID: 1},
		{Op: OpInsert, ID: 2, Vector: []float32{3, 4}},
		{Op: OpMeta, ID: 2, Extra: []byte(`{"c":"d"}`)},
		{Op: OpInsert, ID: 3, Vector: []float32{5, 6}},
	}
	w := writeLog(t, path, recs)

	var h uint64
	want := map[uint64]uint64{0: 0}
	if _, err := Replay(path, func(r Record) error {
		h = RecordHistory(h, r)
		want[r.Seq] = h
		return nil
	}); err != nil {
		t.Fatal(err)
	}
	seq, wh := w.History()
	if seq != 5 || wh != want[5] {
		t.Fatalf("writer history (%d, %x), replay %x", seq, wh, want[5])
	}
	f, err := os.Open(path)
	if err != nil {
		t.Fatal(err)
	}
	defer f.Close()
	for s := uint64(0); s <= 5; s++ {
		got, found, err := HistoryAtFile(f, 0, 0, s)
		if err != nil || !found || got != want[s] {
			t.Fatalf("seq %d: got %x found=%v err=%v, want %x", s, got, found, err, want[s])
		}
	}
	// From a later base, only the records after it are folded.
	got, found, _ := HistoryAtFile(f, 2, want[2], 4)
	if !found || got != want[4] {
		t.Fatalf("from base 2: got %x found=%v, want %x", got, found, want[4])
	}
	if _, found, _ := HistoryAtFile(f, 3, want[3], 2); found {
		t.Fatal("history before the base must not be found")
	}
	if _, found, _ := HistoryAtFile(f, 0, 0, 9); found {
		t.Fatal("history past the end must not be found")
	}
}

// The case the per-record checksum missed: two logs that differ at seq 1
// but hold byte-identical records at seq 2.
func TestHistoryCatchesEarlierDivergence(t *testing.T) {
	dir := t.TempDir()
	same := Record{Op: OpInsert, ID: 9, Vector: []float32{1, 1}}
	a := writeLog(t, filepath.Join(dir, "a"), []Record{{Op: OpInsert, ID: 1, Vector: []float32{1, 0}}, same})
	b := writeLog(t, filepath.Join(dir, "b"), []Record{{Op: OpInsert, ID: 2, Vector: []float32{0, 1}}, same})
	sa, _, _ := SumAt(filepath.Join(dir, "a"), 2)
	sb, _, _ := SumAt(filepath.Join(dir, "b"), 2)
	if sa != sb {
		t.Fatal("test setup: the seq 2 records should be identical")
	}
	_, ha := a.History()
	_, hb := b.History()
	if ha == hb {
		t.Fatal("histories agree although seq 1 differs")
	}
}

// Open rebuilds the history from decoded records, so any payload the
// decoder accepts must re-encode to the same bytes.
func FuzzHistoryCanonical(f *testing.F) {
	for _, r := range []Record{
		{Seq: 1, Op: OpInsert, ID: 7, Vector: []float32{1, -2}, Extra: []byte(`{"a":"b"}`)},
		{Seq: 2, Op: OpDelete, ID: 7},
		{Seq: 3, Op: OpMeta, ID: 7, Extra: []byte("x")},
	} {
		f.Add(encodePayload(r.Seq, r.Op, r.ID, r.Vector, r.Extra))
	}
	f.Fuzz(func(t *testing.T, payload []byte) {
		rec, err := decodePayload(payload)
		if err != nil {
			return
		}
		if RecordHistory(5, rec) != NextHistory(5, payload) {
			t.Fatalf("payload %x does not re-encode canonically", payload)
		}
	})
}

// HistoryAtFile reads whatever is on disk; it must never panic on it.
func FuzzHistoryAtFile(f *testing.F) {
	f.Add(EncodeRecord(Record{Seq: 1, Op: OpInsert, ID: 1, Vector: []float32{1}}), uint64(1))
	f.Fuzz(func(t *testing.T, data []byte, seq uint64) {
		path := filepath.Join(t.TempDir(), "wal")
		if err := os.WriteFile(path, data, 0o644); err != nil {
			t.Fatal(err)
		}
		file, err := os.Open(path)
		if err != nil {
			t.Fatal(err)
		}
		defer file.Close()
		_, _, _ = HistoryAtFile(file, 0, 0, seq%8)
	})
}
