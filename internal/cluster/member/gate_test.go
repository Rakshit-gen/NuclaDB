package member

import (
	"context"
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

func TestGateExcludesSidesAndSharesReads(t *testing.T) {
	var g gate
	var reads, writes, maxReads atomic.Int32
	var wg sync.WaitGroup
	for i := range 64 {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for range 200 {
				if i%2 == 0 {
					g.read()
					n := reads.Add(1)
					for m := maxReads.Load(); n > m && !maxReads.CompareAndSwap(m, n); m = maxReads.Load() {
					}
					if writes.Load() != 0 {
						t.Error("read overlapped a write")
					}
					time.Sleep(time.Microsecond)
					reads.Add(-1)
					g.readDone()
				} else {
					g.write()
					writes.Add(1)
					if reads.Load() != 0 {
						t.Error("write overlapped a read")
					}
					writes.Add(-1)
					g.writeDone()
				}
			}
		}()
	}
	wg.Wait()
	if maxReads.Load() < 2 {
		t.Fatalf("reads never overlapped (max %d at once)", maxReads.Load())
	}
}

// A steady stream of writes must not keep a read out, and vice versa.
func TestGateNoStarvation(t *testing.T) {
	for _, side := range []int{writeSide, readSide} {
		var g gate
		stop := make(chan struct{})
		var wg sync.WaitGroup
		for range 8 {
			wg.Add(1)
			go func() {
				defer wg.Done()
				for {
					select {
					case <-stop:
						return
					default:
					}
					g.enter(side)
					time.Sleep(100 * time.Microsecond)
					g.leave(side)
				}
			}()
		}
		time.Sleep(5 * time.Millisecond)
		done := make(chan struct{})
		go func() { g.enter(1 - side); g.leave(1 - side); close(done) }()
		select {
		case <-done:
		case <-time.After(2 * time.Second):
			t.Fatalf("side %d starved by a stream of side %d", 1-side, side)
		}
		close(stop)
		wg.Wait()
	}
}

func TestConfirmQueueSharesFreshChecks(t *testing.T) {
	var q confirmQueue
	var checks atomic.Int32
	release := make(chan struct{})
	check := func() error {
		checks.Add(1)
		<-release
		return nil
	}
	// The first caller starts a check. Callers arriving while it runs must
	// not reuse it (it began before them); they share the next one.
	first := make(chan error, 1)
	go func() { first <- q.do(context.Background(), check) }()
	for checks.Load() != 1 {
		time.Sleep(time.Millisecond)
	}
	var wg sync.WaitGroup
	var late atomic.Int32
	for range 20 {
		wg.Add(1)
		go func() {
			defer wg.Done()
			if q.do(context.Background(), check) == nil {
				late.Add(1)
			}
		}()
	}
	time.Sleep(20 * time.Millisecond)
	if late.Load() != 0 {
		t.Fatal("a caller was answered by a check that started before it")
	}
	close(release)
	wg.Wait()
	if err := <-first; err != nil {
		t.Fatal(err)
	}
	if late.Load() != 20 || checks.Load() != 2 {
		t.Fatalf("got %d answers from %d checks; want 20 from 2", late.Load(), checks.Load())
	}
}
