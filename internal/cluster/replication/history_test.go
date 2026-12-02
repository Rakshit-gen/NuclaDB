package replication

import (
	"context"
	"net"
	"testing"
	"time"

	"github.com/Rakshit-gen/nucladb/internal/engine"
)

func openEngine(t *testing.T) *engine.Engine {
	t.Helper()
	e, err := engine.Open(t.TempDir(), testConfig())
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = e.Close() })
	return e
}

func insert(t *testing.T, e *engine.Engine, id uint64, v float32) {
	t.Helper()
	if err := e.Insert(id, []float32{v, 1, 0, 0}, nil); err != nil {
		t.Fatal(err)
	}
}

func serve(t *testing.T, ctx context.Context, s *Server) string {
	t.Helper()
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	go func() { _ = s.Serve(ctx, ln) }()
	t.Cleanup(func() { _ = ln.Close() })
	return ln.Addr().String()
}

// follow runs one follow session until the replica holds want vectors.
func follow(t *testing.T, addr string, replica *engine.Engine, want int) {
	t.Helper()
	followUntil(t, addr, replica, func() bool { return replica.Len() == want })
}

// followUntil runs one follow session until ok reports true.
func followUntil(t *testing.T, addr string, replica *engine.Engine, ok func() bool) {
	t.Helper()
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan struct{})
	go func() { _ = Follow(ctx, addr, replica); close(done) }()
	defer func() { cancel(); <-done }()
	for deadline := time.Now().Add(3 * time.Second); !ok(); time.Sleep(10 * time.Millisecond) {
		if time.Now().After(deadline) {
			t.Fatal("follower never reached the expected state")
		}
	}
}

// An old leader's unreplicated tail differs from the new leader's log at
// seq 4, but both logs hold a byte-identical record at seq 5, so the
// single-record checksum check accepts the old leader as a follower and it
// keeps a write the shard never had while missing one it acknowledged.
func TestFollowResyncsWhenOnlyAnEarlierRecordDiffers(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	leader, replica := openEngine(t), openEngine(t)
	for id := uint64(1); id <= 3; id++ {
		insert(t, leader, id, float32(id))
	}
	addr := startServer(t, ctx, leader)
	follow(t, addr, replica, 3)

	insert(t, replica, 100, 100) // seq 4 on the old leader, never replicated
	insert(t, replica, 9, 9)     // seq 5
	insert(t, leader, 200, 200)  // seq 4 on the new leader, acknowledged
	insert(t, leader, 9, 9)      // seq 5, the same bytes

	// The old check sees nothing wrong.
	sum, found, err := replica.RecordSum(5)
	if err != nil || !found {
		t.Fatalf("RecordSum: %v %v", found, err)
	}
	f, resync, err := leader.OpenWALForReplication(5, true, sum)
	if err != nil {
		t.Fatal(err)
	}
	if resync {
		t.Fatal("test setup: expected the single-record check to accept the replica")
	}
	f.Close()

	followUntil(t, addr, replica, func() bool {
		_, _, ok := replica.Get(200)
		return ok
	})
	if _, _, ok := replica.Get(100); ok {
		t.Fatal("replica kept a write the leader never had")
	}
	if _, _, ok := replica.Get(200); !ok {
		t.Fatal("replica is missing the leader's acknowledged write")
	}
	ls, lh := leader.History()
	rs, rh := replica.History()
	if ls != rs || lh != rh {
		t.Fatalf("histories differ after resync: leader (%d, %x), replica (%d, %x)", ls, lh, rs, rh)
	}
}

// After a resync the replica continues the leader's history, so later
// reconnects resume from the live WAL, including right after the leader
// snapshots at the replica's position (which the record check could not
// compare, since the snapshot rotated that record out).
func TestHistoryResumesWithoutSnapshot(t *testing.T) {
	leader, replica := openEngine(t), openEngine(t)
	for id := uint64(1); id <= 4; id++ {
		insert(t, leader, id, float32(id))
	}
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	addr := startServer(t, ctx, leader)
	follow(t, addr, replica, 4)

	if err := leader.Snapshot(); err != nil {
		t.Fatal(err)
	}
	seq, hist := replica.History()
	f, resync, err := leader.OpenWALForHistory(seq, hist)
	if err != nil {
		t.Fatal(err)
	}
	if resync {
		t.Fatal("history check wants a snapshot for a replica level with the leader's snapshot")
	}
	f.Close()
	sum, found, _ := replica.RecordSum(seq)
	if f, resync, _ := leader.OpenWALForReplication(seq, found, sum); !resync {
		f.Close()
		t.Fatal("expected the record check to need a snapshot here (the old limit)")
	}

	// Records after the snapshot are hashed from the snapshot's base.
	insert(t, leader, 5, 5)
	insert(t, leader, 6, 6)
	follow(t, addr, replica, 6)
	insert(t, leader, 7, 7)
	seq, hist = replica.History()
	if f, resync, _ := leader.OpenWALForHistory(seq, hist); resync {
		t.Fatal("a replica a record behind needs a snapshot")
	} else {
		f.Close()
	}
	if f, resync, _ := leader.OpenWALForHistory(seq, hist^1); !resync {
		f.Close()
		t.Fatal("a wrong history was accepted")
	}
}

// A follower falls back to the record check against a leader from before
// history checks, and still replicates.
func TestFollowFallsBackToLegacyLeader(t *testing.T) {
	leader, replica := openEngine(t), openEngine(t)
	insert(t, leader, 1, 1)
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	addr := serve(t, ctx, &Server{Lookup: func(string) (*engine.Engine, error) { return leader, nil }, legacy: true})
	follow(t, addr, replica, 1)
	insert(t, leader, 2, 2)
	follow(t, addr, replica, 2)
}

// A follower that can't reach the leader to ask what it supports must
// fail, not fall back to the weaker check.
func TestFollowDoesNotFallBackWhenUnreachable(t *testing.T) {
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	addr := ln.Addr().String()
	ln.Close()
	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancel()
	if err := Follow(ctx, addr, openEngine(t)); err == nil {
		t.Fatal("Follow succeeded against a closed port")
	}
}

// A follower that fell two leader snapshots behind catches up from the
// leader's WAL archives: it ends on the leader's history without a
// snapshot install, which would have moved its own snapshot sequence.
func TestFollowCatchesUpFromArchives(t *testing.T) {
	for _, retention := range []int64{0, 1 << 20} {
		leader, replica := openEngine(t), openEngine(t)
		leader.SetWALRetention(retention)
		ctx, cancel := context.WithCancel(context.Background())
		addr := startServer(t, ctx, leader)
		insert(t, leader, 1, 1)
		insert(t, leader, 2, 2)
		follow(t, addr, replica, 2)

		for id := uint64(3); id <= 6; id++ {
			insert(t, leader, id, float32(id))
			if id%2 == 0 {
				if err := leader.Snapshot(); err != nil {
					t.Fatal(err)
				}
			}
		}
		insert(t, leader, 7, 7)
		before := replica.SnapshotSeq()
		follow(t, addr, replica, 7)
		cancel()

		ls, lh := leader.History()
		rs, rh := replica.History()
		if ls != rs || lh != rh {
			t.Fatalf("retention %d: replica (%d, %x), leader (%d, %x)", retention, rs, rh, ls, lh)
		}
		snapshotted := replica.SnapshotSeq() != before
		if retention > 0 && snapshotted {
			t.Fatal("caught up by snapshot although archives covered the gap")
		}
		if retention == 0 && !snapshotted {
			t.Fatal("test setup: without archives the replica should need a snapshot")
		}
	}
}
