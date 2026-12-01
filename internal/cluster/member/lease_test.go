package member

import (
	"context"
	"fmt"
	"slices"
	"strconv"
	"testing"
	"time"

	"github.com/Rakshit-gen/nucladb/internal/cluster/router"
	pb "github.com/Rakshit-gen/nucladb/proto/nucladbv1"
)

// A former shard leader that hasn't applied the handover yet still holds a
// read lease. It must not serve a read that misses a write the new leader
// acknowledged before the read began: the new leader holds writes until
// the old lease has run out (see spec/tla/ShardLease.tla).
func TestNoStaleReadAfterHandover(t *testing.T) {
	ctx := context.Background()
	peers := []Peer{newPeer(t, "n0"), newPeer(t, "n1"), newPeer(t, "n2")}
	nodes := map[string]*testNode{}
	for _, p := range peers {
		nodes[p.ID] = startNode(t, p, peers, nil, nil)
	}
	eventually(t, "shards assigned", func() error { return assigned(nodes["n0"].m, 4) })

	// The Raft leader stops rearranging shards, so the handover below stays.
	var raftLeader *Member
	eventually(t, "a Raft leader", func() error {
		for _, n := range nodes {
			if n.m.node.IsLeader() {
				raftLeader = n.m
				return nil
			}
		}
		return fmt.Errorf("none yet")
	})
	for _, n := range nodes {
		n.m.holdConverge.Store(true)
	}

	// A shard n0 leads, copied to the other two.
	shard := -1
	eventually(t, "a shard led by n0", func() error {
		st := nodes["n0"].m.State()
		for s := range 4 {
			if st.ShardLeader[s] == "n0" && st.Moving[s] == "" {
				shard = s
				return nil
			}
		}
		return fmt.Errorf("none yet: %v", st.ShardLeader)
	})
	for _, id := range []string{"n1", "n2"} {
		if !slices.Contains(raftLeader.State().ShardReplicas[shard], id) {
			if err := raftLeader.node.AddShardReplica(shard, id); err != nil {
				t.Fatal(err)
			}
		}
	}
	id := 0
	for router.ShardFor(uint64(id), 4) != shard {
		id++
	}
	name := router.ShardTenant("", shard)
	insert := func(addr string, v float32) {
		t.Helper()
		c := client(t, addr, adminKey)
		eventually(t, "write through "+addr, func() error {
			wctx, cancel := context.WithTimeout(ctx, 2*time.Second)
			defer cancel()
			_, err := c.Insert(wctx, &pb.InsertRequest{Vector: &pb.Vector{Id: strconv.Itoa(id), Values: []float32{v, v}}})
			return err
		})
	}
	insert(peers[0].API, 1)
	eventually(t, "n1 has the first write", func() error {
		e, err := nodes["n1"].m.cfg.Store.Engine(name)
		if err != nil {
			return err
		}
		if v, _, ok := e.Get(uint64(id)); !ok || v[0] != 1 {
			return fmt.Errorf("not yet")
		}
		return nil
	})

	// n0 takes a lease, then stops seeing topology changes.
	done, err := nodes["n0"].m.BeforeRead(ctx, name)
	if err != nil {
		t.Fatal(err)
	}
	done()
	nodes["n0"].m.holdTopology.Store(true)

	if err := raftLeader.node.SetShardLeader(shard, "n1"); err != nil {
		t.Fatal(err)
	}
	insert(peers[1].API, 2)

	// n0 still believes it leads, at its old epoch.
	if st := nodes["n0"].m.state.Load(); st.ShardLeader[shard] != "n0" {
		t.Fatalf("n0 applied the handover; the test needs it not to")
	}
	done, err = nodes["n0"].m.BeforeRead(ctx, name)
	if err != nil {
		return // refused: the lease had run out and Raft said no
	}
	defer done()
	e, err := nodes["n0"].m.cfg.Store.Engine(name)
	if err != nil {
		t.Fatal(err)
	}
	if v, _, ok := e.Get(uint64(id)); !ok || v[0] != 2 {
		t.Fatalf("n0 served a read missing a write acknowledged before it: got %v", v)
	}
}
