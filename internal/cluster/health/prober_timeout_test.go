package health

import (
	"context"
	"net"
	"testing"
	"time"
)

// TestProbeBoundedByContext checks a node that accepts TCP but never
// answers can't hang the prober: the connection is made inside Check, so
// the probe's context deadline covers the dial too.
func TestProbeBoundedByContext(t *testing.T) {
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	defer ln.Close()
	go func() {
		for {
			c, err := ln.Accept()
			if err != nil {
				return
			}
			defer c.Close() // hold it open, say nothing
		}
	}()

	ctx, cancel := context.WithTimeout(context.Background(), 300*time.Millisecond)
	defer cancel()
	start := time.Now()
	if err := (GRPCProber{}).Probe(ctx, ln.Addr().String()); err == nil {
		t.Fatal("probe of a silent node succeeded")
	}
	if d := time.Since(start); d > 2*time.Second {
		t.Fatalf("probe took %v with a 300ms deadline", d)
	}
}
