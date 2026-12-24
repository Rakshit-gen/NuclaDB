package engine

import (
	"strconv"
	"sync"
	"time"
	"testing"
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
