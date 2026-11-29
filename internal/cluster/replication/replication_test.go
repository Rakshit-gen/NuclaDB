package replication

import (
	"context"
	"net"
	"testing"
	"time"

	"github.com/Rakshit-gen/nucladb/internal/cluster/clustertls"
	"github.com/Rakshit-gen/nucladb/internal/engine"
	"github.com/Rakshit-gen/nucladb/internal/index/hnsw"
)

func testConfig() hnsw.Config {
	return hnsw.Config{Dim: 4, M: 16, EfConstruction: 100, Metric: hnsw.L2(), Seed: 1}
}

func startServer(t *testing.T, ctx context.Context, e *engine.Engine) string {
	t.Helper()
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("Listen: %v", err)
	}
	go func() { _ = Serve(ctx, ln, e) }()
	t.Cleanup(func() { _ = ln.Close() })
	return ln.Addr().String()
}

func awaitLen(t *testing.T, e *engine.Engine, want int, timeout time.Duration) {
	t.Helper()
	deadline := time.Now().Add(timeout)
	for {
		if e.Len() == want {
			return
		}
		if time.Now().After(deadline) {
			t.Fatalf("Len()=%d after timeout, want %d", e.Len(), want)
		}
		time.Sleep(10 * time.Millisecond)
	}
}

// TestFollowStreamsLiveWrites verifies the common case: a follower joins
// a fresh leader (no snapshot yet needed) and sees both the leader's
// pre-existing writes and writes made after it connects.
func TestFollowStreamsLiveWrites(t *testing.T) {
	leader, err := engine.Open(t.TempDir(), testConfig())
	if err != nil {
		t.Fatal(err)
	}
	defer leader.Close()

	if err := leader.Insert(1, []float32{1, 0, 0, 0}, map[string]string{"team": "search"}); err != nil {
		t.Fatal(err)
	}

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	addr := startServer(t, ctx, leader)

	follower, err := engine.Open(t.TempDir(), testConfig())
	if err != nil {
		t.Fatal(err)
	}
	defer follower.Close()

	followCtx, followCancel := context.WithCancel(context.Background())
	defer followCancel()
	go func() { _ = Follow(followCtx, addr, follower) }()

	awaitLen(t, follower, 1, 2*time.Second)

	if err := leader.Insert(2, []float32{0, 1, 0, 0}, nil); err != nil {
		t.Fatal(err)
	}
	awaitLen(t, follower, 2, 2*time.Second)

	res, err := follower.Search([]float32{1, 0, 0, 0}, 1, 10, nil)
	if err != nil {
		t.Fatal(err)
	}
	if len(res) != 1 || res[0].ID != 1 || res[0].Metadata["team"] != "search" {
		t.Fatalf("follower.Search() = %+v, want id=1 team=search", res)
	}
}

// TestFollowBootstrapsLateJoiningReplica is the case wal.Follow alone
// can't handle: a follower joins *after* the leader has already
// snapshotted (and rotated its WAL past the point the follower would need
// to start from), so replication must transfer a snapshot before it can
// catch up live — the same role a base backup plays before Postgres-style
// streaming replication.
func TestFollowBootstrapsLateJoiningReplica(t *testing.T) {
	leader, err := engine.Open(t.TempDir(), testConfig())
	if err != nil {
		t.Fatal(err)
	}
	defer leader.Close()

	if err := leader.Insert(1, []float32{1, 0, 0, 0}, map[string]string{"team": "search"}); err != nil {
		t.Fatal(err)
	}
	if err := leader.Insert(2, []float32{0, 1, 0, 0}, nil); err != nil {
		t.Fatal(err)
	}
	if err := leader.Snapshot(); err != nil {
		t.Fatal(err) // rotates the WAL — a fresh follower's fromSeq=0 no longer covers these writes
	}

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	addr := startServer(t, ctx, leader)

	follower, err := engine.Open(t.TempDir(), testConfig())
	if err != nil {
		t.Fatal(err)
	}
	defer follower.Close()

	followCtx, followCancel := context.WithCancel(context.Background())
	defer followCancel()
	go func() { _ = Follow(followCtx, addr, follower) }()

	awaitLen(t, follower, 2, 2*time.Second)

	// And a write made after the bootstrap should still replicate live.
	if err := leader.Insert(3, []float32{0, 0, 1, 0}, nil); err != nil {
		t.Fatal(err)
	}
	awaitLen(t, follower, 3, 2*time.Second)
}

// TestFollowSurvivesLeaderSnapshotMidStream verifies a follower already
// attached and caught up doesn't stall or diverge when the leader
// snapshots (rotating its WAL) while the follower is live-streaming.
func TestFollowSurvivesLeaderSnapshotMidStream(t *testing.T) {
	leader, err := engine.Open(t.TempDir(), testConfig())
	if err != nil {
		t.Fatal(err)
	}
	defer leader.Close()

	if err := leader.Insert(1, []float32{1, 0, 0, 0}, nil); err != nil {
		t.Fatal(err)
	}

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	addr := startServer(t, ctx, leader)

	follower, err := engine.Open(t.TempDir(), testConfig())
	if err != nil {
		t.Fatal(err)
	}
	defer follower.Close()

	followCtx, followCancel := context.WithCancel(context.Background())
	defer followCancel()
	go func() { _ = Follow(followCtx, addr, follower) }()

	awaitLen(t, follower, 1, 2*time.Second)

	if err := leader.Snapshot(); err != nil {
		t.Fatal(err)
	}
	if err := leader.Insert(2, []float32{0, 1, 0, 0}, nil); err != nil {
		t.Fatal(err)
	}

	awaitLen(t, follower, 2, 2*time.Second)
}

// TestFollowResyncsDivergedReplica covers a failover leftover: a replica
// whose log disagrees with the new leader's, either at the same length or
// running ahead of it, must end up with the leader's data, not keep its own.
func TestFollowResyncsDivergedReplica(t *testing.T) {
	for _, tc := range []struct {
		name     string
		ownWrite int // records the replica wrote on its own
	}{
		{"same length, different records", 3},
		{"replica ahead of the leader", 6},
	} {
		t.Run(tc.name, func(t *testing.T) {
			leader, err := engine.Open(t.TempDir(), testConfig())
			if err != nil {
				t.Fatal(err)
			}
			defer leader.Close()
			for id := uint64(1); id <= 3; id++ {
				if err := leader.Insert(id, []float32{float32(id), 0, 0, 0}, nil); err != nil {
					t.Fatal(err)
				}
			}

			replica, err := engine.Open(t.TempDir(), testConfig())
			if err != nil {
				t.Fatal(err)
			}
			defer replica.Close()
			for i := 0; i < tc.ownWrite; i++ {
				if err := replica.Insert(uint64(100+i), []float32{0, float32(i), 0, 0}, nil); err != nil {
					t.Fatal(err)
				}
			}

			ctx, cancel := context.WithCancel(context.Background())
			defer cancel()
			go func() { _ = Follow(ctx, startServer(t, ctx, leader), replica) }()

			deadline := time.Now().Add(3 * time.Second)
			for {
				_, _, stale := replica.Get(100)
				_, _, have := replica.Get(3)
				if have && !stale && replica.Len() == 3 {
					break
				}
				if time.Now().After(deadline) {
					t.Fatalf("replica never resynced: Len=%d, has leader id 3=%v, still has own id 100=%v", replica.Len(), have, stale)
				}
				time.Sleep(10 * time.Millisecond)
			}
		})
	}
}

// TestFollowWakesOnWrite checks a write reaches the follower from the
// leader's WAL notification, well before the fallback poll would find it.
func TestFollowWakesOnWrite(t *testing.T) {
	leader, err := engine.Open(t.TempDir(), testConfig())
	if err != nil {
		t.Fatal(err)
	}
	defer leader.Close()
	follower, err := engine.Open(t.TempDir(), testConfig())
	if err != nil {
		t.Fatal(err)
	}
	defer follower.Close()

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	go func() { _ = Follow(ctx, startServer(t, ctx, leader), follower) }()

	// Let the stream settle into waiting, then time a handful of writes.
	time.Sleep(100 * time.Millisecond)
	for id := uint64(1); id <= 5; id++ {
		start := time.Now()
		if err := leader.Insert(id, []float32{float32(id), 0, 0, 0}, nil); err != nil {
			t.Fatal(err)
		}
		awaitLen(t, follower, int(id), 2*time.Second)
		if took := time.Since(start); took > pollInterval/4 {
			t.Fatalf("write %d took %s to replicate, want well under the %s poll", id, took, pollInterval)
		}
	}
}

// One ServeNamed listener streams each follower the engine it names, and
// drops a follower whose name it doesn't know.
func TestServeNamedPicksEngineByName(t *testing.T) {
	leaders := map[string]*engine.Engine{}
	for i, name := range []string{"shard-0", "shard-1"} {
		e, err := engine.Open(t.TempDir(), testConfig())
		if err != nil {
			t.Fatal(err)
		}
		defer e.Close()
		for id := 0; id <= i; id++ {
			if err := e.Insert(uint64(id), []float32{float32(id), 0, 0, 0}, nil); err != nil {
				t.Fatal(err)
			}
		}
		leaders[name] = e
	}
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	go func() {
		_ = ServeNamed(ctx, ln, func(name string) (*engine.Engine, error) {
			if e, ok := leaders[name]; ok {
				return e, nil
			}
			return nil, engine.ErrTenantNotFound
		})
	}()

	follower, err := engine.Open(t.TempDir(), testConfig())
	if err != nil {
		t.Fatal(err)
	}
	defer follower.Close()
	go func() { _ = FollowNamed(ctx, ln.Addr().String(), "shard-1", follower) }()
	awaitLen(t, follower, 2, 2*time.Second)

	stranger, err := engine.Open(t.TempDir(), testConfig())
	if err != nil {
		t.Fatal(err)
	}
	defer stranger.Close()
	if err := FollowNamed(ctx, ln.Addr().String(), "shard-9", stranger); err == nil {
		t.Fatal("follow of an unknown name returned no error")
	}
}

// Over mutual TLS a follower streams, acks what it applied and reports
// progress; a client without a certificate gets nothing.
func TestTLSFollowAcksAndProgress(t *testing.T) {
	ca, err := clustertls.NewCA(time.Hour)
	if err != nil {
		t.Fatal(err)
	}
	cert, _, _, err := ca.Issue("n", []string{"127.0.0.1"}, time.Hour)
	if err != nil {
		t.Fatal(err)
	}
	cfg := clustertls.Config(cert, ca.Pool())

	leader, err := engine.Open(t.TempDir(), testConfig())
	if err != nil {
		t.Fatal(err)
	}
	defer leader.Close()
	for id := uint64(1); id <= 3; id++ {
		if err := leader.Insert(id, []float32{float32(id), 0, 0, 0}, nil); err != nil {
			t.Fatal(err)
		}
	}
	acked := make(chan uint64, 100)
	srv := &Server{
		Lookup: func(string) (*engine.Engine, error) { return leader, nil },
		TLS:    cfg,
		OnAck:  func(_ string, seq uint64) { acked <- seq },
	}
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	go func() { _ = srv.Serve(ctx, ln) }()
	addr := ln.Addr().String()

	follower, err := engine.Open(t.TempDir(), testConfig())
	if err != nil {
		t.Fatal(err)
	}
	defer follower.Close()
	go func() { _ = (Client{TLS: cfg}).Follow(ctx, addr, "s", follower) }()
	awaitLen(t, follower, 3, 2*time.Second)
	if err := leader.Insert(4, []float32{4, 0, 0, 0}, nil); err != nil {
		t.Fatal(err)
	}
	want := leader.LastSeq()
	deadline := time.After(2 * time.Second)
	for got := uint64(0); got < want; {
		select {
		case got = <-acked:
		case <-deadline:
			t.Fatalf("no ack for seq %d", want)
		}
	}
	seq, err := (Client{TLS: cfg}).Progress(ctx, addr, "s")
	if err != nil || seq != want {
		t.Fatalf("progress = %d, %v; want %d", seq, err, want)
	}
	if _, err := (Client{}).Progress(ctx, addr, "s"); err == nil {
		t.Fatal("plain TCP client got progress from a TLS server")
	}
}

// CurrentProgress answers only for a copy the server's Current hook
// vouches for, and FollowReady says when a follower has passed the
// handshake.
func TestCurrentProgressAndReady(t *testing.T) {
	leader, err := engine.Open(t.TempDir(), testConfig())
	if err != nil {
		t.Fatal(err)
	}
	defer leader.Close()
	for id := range 3 {
		if err := leader.Insert(uint64(id), []float32{float32(id), 0, 0, 0}, nil); err != nil {
			t.Fatal(err)
		}
	}
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	current := map[string]bool{"in-step": true}
	srv := &Server{
		Lookup:  func(string) (*engine.Engine, error) { return leader, nil },
		Current: func(name string) bool { return current[name] },
	}
	go func() { _ = srv.Serve(ctx, ln) }()
	addr := ln.Addr().String()

	pctx, pcancel := context.WithTimeout(ctx, 2*time.Second)
	defer pcancel()
	if seq, err := (Client{}).CurrentProgress(pctx, addr, "in-step"); err != nil || seq != leader.LastSeq() {
		t.Fatalf("in-step copy: %d, %v; want %d", seq, err, leader.LastSeq())
	}
	if _, err := (Client{}).CurrentProgress(pctx, addr, "stale"); err == nil {
		t.Fatal("a copy the server doesn't vouch for reported progress")
	}
	if _, err := (Client{}).Progress(pctx, addr, "stale"); err != nil {
		t.Fatalf("plain progress: %v", err)
	}

	follower, err := engine.Open(t.TempDir(), testConfig())
	if err != nil {
		t.Fatal(err)
	}
	defer follower.Close()
	ready := make(chan uint64, 1)
	go func() {
		_ = (Client{}).FollowReady(ctx, addr, "x", follower, func() { ready <- follower.LastSeq() })
	}()
	select {
	case seq := <-ready:
		// In step means a prefix of the leader's log, not caught up.
		if seq > leader.LastSeq() {
			t.Fatalf("ready at seq %d, past the leader's %d", seq, leader.LastSeq())
		}
	case <-time.After(2 * time.Second):
		t.Fatal("FollowReady never called ready")
	}
	awaitLen(t, follower, 3, 2*time.Second)
}
