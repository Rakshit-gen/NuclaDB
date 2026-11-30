package wal

import (
	"errors"
	"os"
	"syscall"
	"testing"
)

func TestAppendBatchDoesNotAcknowledgeDiskFull(t *testing.T) {
	full, err := os.OpenFile("/dev/full", os.O_WRONLY, 0)
	if errors.Is(err, os.ErrNotExist) {
		t.Skip("/dev/full is unavailable")
	}
	if err != nil {
		t.Fatal(err)
	}
	w := &Writer{f: full, nextSeq: 42}
	t.Cleanup(func() {
		if err := w.Close(); err != nil {
			t.Error(err)
		}
	})
	batch := []Record{
		{Op: OpInsert, ID: 1, Vector: []float32{1}},
		{Op: OpInsert, ID: 2, Vector: []float32{2}},
	}
	seqs, err := w.AppendBatch(batch)
	if !errors.Is(err, syscall.ENOSPC) || len(seqs) != 0 || w.nextSeq != 42 {
		t.Fatalf("disk-full append = %v, %v, next sequence %d", seqs, err, w.nextSeq)
	}
	if _, err := w.AppendBatch(batch); !errors.Is(err, ErrWriterFailed) {
		t.Fatalf("retry after disk-full append = %v, want ErrWriterFailed", err)
	}
}
