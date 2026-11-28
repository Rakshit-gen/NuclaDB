package wal

import (
	"path/filepath"
	"testing"
	"time"
)

func TestSyncEveryDefersFsync(t *testing.T) {
	path := filepath.Join(t.TempDir(), "wal.log")
	w, err := OpenWriter(path, 0)
	if err != nil {
		t.Fatal(err)
	}
	w.SyncEvery(20 * time.Millisecond)
	for i := range 200 {
		if _, err := w.Append(OpInsert, uint64(i), []float32{1, 2}); err != nil {
			t.Fatal(err)
		}
	}
	w.mu.Lock()
	dirty := w.dirty
	w.mu.Unlock()
	if !dirty {
		t.Fatal("appends in interval mode fsynced inline")
	}
	deadline := time.Now().Add(2 * time.Second)
	for {
		w.mu.Lock()
		dirty = w.dirty
		w.mu.Unlock()
		if !dirty {
			break
		}
		if time.Now().After(deadline) {
			t.Fatal("background fsync never ran")
		}
		time.Sleep(5 * time.Millisecond)
	}
	if _, err := w.Append(OpInsert, 200, []float32{1, 2}); err != nil {
		t.Fatal(err)
	}
	if err := w.Close(); err != nil { // fsyncs the last append
		t.Fatal(err)
	}
	n := 0
	if _, err := Replay(path, func(Record) error { n++; return nil }); err != nil || n != 201 {
		t.Fatalf("replayed %d records, err %v; want 201", n, err)
	}
}
