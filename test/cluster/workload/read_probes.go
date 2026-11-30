package main

import (
	"context"
	"fmt"
	"sync"
	"sync/atomic"
	"time"

	"github.com/Rakshit-gen/nucladb/client"
)

// Probe immutable IDs only after the writer has received an acknowledgement.
// Transport errors count towards read unavailability, while a successful
// response that omits the record is a visibility violation.
func probeReads(ctx context.Context, clients []*client.Client, deadline time.Time, latest *atomic.Pointer[string]) <-chan bool {
	results := make(chan bool, 1)
	go func() {
		ctx, cancel := context.WithDeadline(ctx, deadline)
		defer cancel()
		var wg sync.WaitGroup
		var failed atomic.Bool
		for endpoint, c := range clients {
			wg.Go(func() {
				tick := time.NewTicker(100 * time.Millisecond)
				defer tick.Stop()
				var found, unavailable, missing int
				defer func() {
					fmt.Printf("read probes endpoint %d: %d visible, %d errors, %d visibility violations\n",
						endpoint, found, unavailable, missing)
					if found == 0 || missing != 0 {
						failed.Store(true)
					}
				}()
				for {
					select {
					case <-ctx.Done():
						return
					case <-tick.C:
					}
					id := latest.Load()
					if id == nil {
						continue
					}
					readCtx, stop := context.WithTimeout(ctx, time.Second)
					record, err := c.Get(readCtx, *id)
					stop()
					switch {
					case err != nil:
						unavailable++
					case record == nil || record.ID != *id:
						if missing == 0 {
							fmt.Printf("endpoint %d did not return acknowledged ID %s\n", endpoint, *id)
						}
						missing++
					default:
						found++
					}
				}
			})
		}
		wg.Wait()
		results <- !failed.Load()
	}()
	return results
}
