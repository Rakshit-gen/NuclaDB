package replication

import (
	"context"
	"errors"
	"net"
	"sync/atomic"
	"testing"
	"time"
)

// countingListener counts accepted connections.
type countingListener struct {
	net.Listener
	n atomic.Int32
}

func (l *countingListener) Accept() (net.Conn, error) {
	c, err := l.Listener.Accept()
	if err == nil {
		l.n.Add(1)
	}
	return c, err
}

func startRequestServer(t *testing.T, s *Server) (string, *countingListener) {
	t.Helper()
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	cl := &countingListener{Listener: ln}
	ctx, cancel := context.WithCancel(context.Background())
	t.Cleanup(cancel)
	go func() { _ = s.Serve(ctx, cl) }()
	return ln.Addr().String(), cl
}

func TestQueryReusesConnections(t *testing.T) {
	s := &Server{Handle: func(_ context.Context, op string, p []byte) ([]byte, error) {
		if string(p) == "fail" {
			return nil, errors.New("refused")
		}
		return append([]byte(op+":"), p...), nil
	}}
	addr, ln := startRequestServer(t, s)
	c := NewClient(nil)
	defer c.CloseIdle()
	ctx := context.Background()
	for i := range 200 {
		p := "x"
		if i%10 == 0 {
			p = "fail" // an error answer must leave the connection usable
		}
		got, err := c.Query(ctx, addr, "op", []byte(p))
		if p == "fail" {
			if err == nil || err.Error() != "refused" {
				t.Fatalf("call %d: err %v, want refused", i, err)
			}
			continue
		}
		if err != nil || string(got) != "op:x" {
			t.Fatalf("call %d: %q, %v", i, got, err)
		}
	}
	if n := ln.n.Load(); n != 1 {
		t.Fatalf("200 sequential queries opened %d connections, want 1", n)
	}
	// Request still uses one connection per call.
	for range 3 {
		if _, err := c.Request(ctx, addr, "op", []byte("x")); err != nil {
			t.Fatal(err)
		}
	}
	if n := ln.n.Load(); n != 4 {
		t.Fatalf("got %d connections after 3 requests, want 4", n)
	}
}

// A server that closes after one answer (as v1.0.0 did) must still work:
// the reused connection fails and Query resends on a new one.
func TestQueryRetriesClosedConnection(t *testing.T) {
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	defer ln.Close()
	var handled atomic.Int32
	go func() {
		for {
			conn, err := ln.Accept()
			if err != nil {
				return
			}
			go func() {
				defer conn.Close()
				var open [2]byte
				if _, err := conn.Read(open[:]); err != nil {
					return
				}
				name := make([]byte, open[1])
				if _, err := conn.Read(name); err != nil {
					return
				}
				if _, err := readFrame(conn); err != nil {
					return
				}
				handled.Add(1)
				_, _ = conn.Write([]byte{1})
				_ = writeFrame(conn, []byte("ok"))
			}()
		}
	}()
	c := NewClient(nil)
	defer c.CloseIdle()
	for i := range 5 {
		ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
		got, err := c.Query(ctx, ln.Addr().String(), "op", nil)
		cancel()
		if err != nil || string(got) != "ok" {
			t.Fatalf("call %d: %q, %v", i, got, err)
		}
	}
	if n := handled.Load(); n != 5 {
		t.Fatalf("server handled %d requests, want 5", n)
	}
}
