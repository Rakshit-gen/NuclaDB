package wal

import (
	"path/filepath"
	"testing"
	"time"
)

func dirty(w *Writer) bool {
	w.mu.Lock()
	defer w.mu.Unlock()
	return w.dirty
}

func TestSyncEveryDefersFsync(t *testing.T) {
	path := filepath.Join(t.TempDir(), "wal.log")
	w, err := OpenWriter(path, 0)
	if err != nil {
		t.Fatal(err)
	}
	w.SyncEvery(time.Hour) // long enough that only Close can flush
	for i := range 200 {
		if _, err := w.Append(OpInsert, uint64(i), []float32{1, 2}); err != nil {
			t.Fatal(err)
		}
	}
	if !dirty(w) {
		t.Fatal("appends in interval mode fsynced inline")
	}
	if err := w.Close(); err != nil { // fsyncs what's pending
		t.Fatal(err)
	}
	n := 0
	if _, err := Replay(path, func(Record) error { n++; return nil }); err != nil || n != 200 {
		t.Fatalf("replayed %d records, err %v; want 200", n, err)
	}
}

func TestSyncEveryFlushesInBackground(t *testing.T) {
	w, err := OpenWriter(filepath.Join(t.TempDir(), "wal.log"), 0)
	if err != nil {
		t.Fatal(err)
	}
	defer w.Close()
	w.SyncEvery(5 * time.Millisecond)
	if _, err := w.Append(OpInsert, 1, []float32{1, 2}); err != nil {
		t.Fatal(err)
	}
	for deadline := time.Now().Add(5 * time.Second); dirty(w); time.Sleep(2 * time.Millisecond) {
		if time.Now().After(deadline) {
			t.Fatal("background fsync never ran")
		}
	}
}
