package engine

import (
	"strconv"
	"sync"
	"testing"
	"time"
)

// An upsert replaces a vector and its metadata together, so a read never
// sees one from one write and the other from another.
func TestGetNeverMixesTwoUpserts(t *testing.T) {
	e, err := Open(t.TempDir(), testConfig())
	if err != nil {
		t.Fatal(err)
	}
	defer e.Close()
	e.SetSyncInterval(time.Second) // no fsync per write; only the apply order matters here
	put := func(k int) error {
		v := make([]float32, 8)
		v[0] = float32(k)
		return e.Insert(1, v, map[string]string{"k": strconv.Itoa(k)})
	}
	if err := put(0); err != nil {
		t.Fatal(err)
	}
	var wg sync.WaitGroup
	stop := make(chan struct{})
	wg.Add(1)
	go func() {
		defer wg.Done()
		for k := 1; k <= 2000; k++ {
			if err := put(k); err != nil {
				t.Error(err)
				break
			}
		}
		close(stop)
	}()
	for {
		select {
		case <-stop:
			wg.Wait()
			return
		default:
		}
		v, md, ok := e.Get(1)
		if !ok {
			t.Fatal("id 1 missing")
		}
		if want := strconv.Itoa(int(v[0])); md["k"] != want {
			t.Fatalf("vector from write %s, metadata from write %s", want, md["k"])
		}
	}
}

// A metadata update queued behind a delete of the same id finds it gone,
// and says so instead of reporting an update nothing holds.
func TestUpdateMetadataAfterQueuedDelete(t *testing.T) {
	e, err := Open(t.TempDir(), testConfig())
	if err != nil {
		t.Fatal(err)
	}
	defer e.Close()
	if err := e.Insert(1, make([]float32, 8), nil); err != nil {
		t.Fatal(err)
	}
	// Hold mu so the delete leads a group commit and waits, and the
	// update, which still sees id 1, queues behind it.
	e.mu.Lock()
	deleted := make(chan error, 1)
	go func() { deleted <- e.Delete(1) }()
	waitQueue(t, e, func(flushing bool, n int) bool { return flushing && n == 0 }) // the delete took its group
	updated := make(chan error, 1)
	go func() { updated <- e.UpdateMetadata(1, map[string]string{"k": "v"}) }()
	waitQueue(t, e, func(_ bool, n int) bool { return n == 1 })
	e.mu.Unlock()
	if err := <-deleted; err != nil {
		t.Fatal(err)
	}
	if err := <-updated; err != ErrNotFound {
		t.Fatalf("UpdateMetadata of a deleted id = %v, want ErrNotFound", err)
	}
}

// waitQueue waits until ok holds for the group commit state.
func waitQueue(t *testing.T, e *Engine, ok func(flushing bool, queued int) bool) {
	t.Helper()
	for deadline := time.Now().Add(2 * time.Second); ; time.Sleep(time.Millisecond) {
		e.qmu.Lock()
		done := ok(e.flushing, len(e.queue))
		e.qmu.Unlock()
		if done {
			return
		}
		if time.Now().After(deadline) {
			e.mu.Unlock() // let Close run
			t.Fatal("group commit never reached the expected state")
		}
	}
}
