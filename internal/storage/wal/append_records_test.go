package wal

import (
	"path/filepath"
	"testing"
)

func TestAppendRecords(t *testing.T) {
	path := filepath.Join(t.TempDir(), "wal.log")
	w, err := OpenWriter(path, 0)
	if err != nil {
		t.Fatal(err)
	}
	next := w.nextSeq
	recs := []Record{
		{Seq: next, Op: OpInsert, ID: 1, Vector: []float32{1, 2}},
		{Seq: next + 1, Op: OpInsert, ID: 2, Vector: []float32{3, 4}},
		{Seq: next + 2, Op: OpDelete, ID: 1},
	}
	if err := w.AppendRecords(recs); err != nil {
		t.Fatal(err)
	}
	gap := []Record{{Seq: next + 3, Op: OpInsert, ID: 3, Vector: []float32{5, 6}}, {Seq: next + 5, Op: OpDelete, ID: 3}}
	if err := w.AppendRecords(gap); err == nil {
		t.Fatal("a gap in sequence numbers was accepted")
	}
	// The refused batch wrote nothing, so the next record still fits.
	if err := w.AppendRecord(Record{Seq: next + 3, Op: OpInsert, ID: 4, Vector: []float32{7, 8}}); err != nil {
		t.Fatal(err)
	}
	w.Close()

	var ids []uint64
	if _, err := Replay(path, func(r Record) error { ids = append(ids, r.ID); return nil }); err != nil {
		t.Fatal(err)
	}
	if len(ids) != 4 || ids[0] != 1 || ids[1] != 2 || ids[2] != 1 || ids[3] != 4 {
		t.Fatalf("replayed ids %v", ids)
	}
}
