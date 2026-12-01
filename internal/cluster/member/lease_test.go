package member

import (
	"context"
	"errors"
	"fmt"
	"math"
	"math/rand"
	"slices"
	"strconv"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/anishathalye/porcupine"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	"github.com/Rakshit-gen/nucladb/internal/api/writeoutcome"
	"github.com/Rakshit-gen/nucladb/internal/cluster/router"
	pb "github.com/Rakshit-gen/nucladb/proto/nucladbv1"
)

// leaseCluster is three nodes with one shard led by n0 and copied to the
// other two. The Raft leader stops rearranging shards, so the handovers a
// test makes stay put.
type leaseCluster struct {
	nodes  map[string]*testNode
	peers  []Peer
	raft   *Member // the Raft leader
	shard  int
	tenant string // the shard's default tenant
}

func newLeaseCluster(t *testing.T) *leaseCluster {
	t.Helper()
	c := &leaseCluster{nodes: map[string]*testNode{}}
	c.peers = []Peer{newPeer(t, "n0"), newPeer(t, "n1"), newPeer(t, "n2")}
	for _, p := range c.peers {
		c.nodes[p.ID] = startNode(t, p, c.peers, nil, nil)
	}
	eventually(t, "shards assigned", func() error { return assigned(c.nodes["n0"].m, 4) })
	eventually(t, "a Raft leader", func() error {
		for _, n := range c.nodes {
			if n.m.node.IsLeader() {
				c.raft = n.m
				return nil
			}
		}
		return fmt.Errorf("none yet")
	})
	for _, n := range c.nodes {
		n.m.holdConverge.Store(true)
	}
	c.shard = -1
	eventually(t, "a shard led by n0", func() error {
		st := c.nodes["n0"].m.State()
		for s := range 4 {
			if st.ShardLeader[s] == "n0" && st.Moving[s] == "" {
				c.shard = s
				return nil
			}
		}
		return fmt.Errorf("none yet: %v", st.ShardLeader)
	})
	for _, id := range []string{"n1", "n2"} {
		if !slices.Contains(c.raft.State().ShardReplicas[c.shard], id) {
			if err := c.raft.node.AddShardReplica(c.shard, id); err != nil {
				t.Fatal(err)
			}
		}
	}
	c.tenant = router.ShardTenant("", c.shard)
	return c
}

// ids returns the first n vector ids that land on the cluster's shard.
func (c *leaseCluster) ids(n int) []int {
	var out []int
	for id := 0; len(out) < n; id++ {
		if router.ShardFor(uint64(id), 4) == c.shard {
			out = append(out, id)
		}
	}
	return out
}

func (c *leaseCluster) insert(t *testing.T, node string, id int, v float32) {
	t.Helper()
	cl := client(t, c.nodes[node].m.cfg.Self.API, adminKey)
	eventually(t, "write through "+node, func() error {
		ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
		defer cancel()
		_, err := cl.Insert(ctx, &pb.InsertRequest{Vector: &pb.Vector{Id: strconv.Itoa(id), Values: []float32{v, v}}})
		return err
	})
}

// value is id's first coordinate on node, or 0 if node lacks it.
func (c *leaseCluster) value(t *testing.T, node string, id int) float32 {
	t.Helper()
	e, err := c.nodes[node].m.cfg.Store.Engine(c.tenant)
	if err != nil {
		t.Fatal(err)
	}
	if v, _, ok := e.Get(uint64(id)); ok {
		return v[0]
	}
	return 0
}

func (c *leaseCluster) waitValue(t *testing.T, node string, id int, want float32) {
	t.Helper()
	eventually(t, node+" has the write", func() error {
		if got := c.value(t, node, id); got != want {
			return fmt.Errorf("got %v", got)
		}
		return nil
	})
}

func (c *leaseCluster) waitLeader(t *testing.T, node, leader string) {
	t.Helper()
	eventually(t, node+" sees "+leader+" lead", func() error {
		if st := c.nodes[node].m.state.Load(); st.ShardLeader[c.shard] != leader {
			return fmt.Errorf("sees %s", st.ShardLeader[c.shard])
		}
		return nil
	})
}

// checkRead asks node to read id under whatever lease it holds. A refusal
// is fine; serving anything but want is a stale read.
func (c *leaseCluster) checkRead(t *testing.T, node string, id int, want float32) {
	t.Helper()
	done, err := c.nodes[node].m.BeforeRead(context.Background(), c.tenant)
	if err != nil {
		return
	}
	defer done()
	if got := c.value(t, node, id); got != want {
		t.Fatalf("%s served %v for a key whose acknowledged value is %v", node, got, want)
	}
}

// A former shard leader that hasn't applied the handover yet still holds a
// read lease. It must not serve a read that misses a write the new leader
// acknowledged before the read began: the new leader holds writes until
// the old lease has run out (see spec/tla/ShardLease.tla).
func TestNoStaleReadAfterHandover(t *testing.T) {
	c := newLeaseCluster(t)
	id := c.ids(1)[0]
	c.insert(t, "n0", id, 1)
	c.waitValue(t, "n1", id, 1)

	// n0 takes a lease, then stops seeing topology changes.
	done, err := c.nodes["n0"].m.BeforeRead(context.Background(), c.tenant)
	if err != nil {
		t.Fatal(err)
	}
	done()
	c.nodes["n0"].m.holdTopology.Store(true)

	if err := c.raft.node.SetShardLeader(c.shard, "n1"); err != nil {
		t.Fatal(err)
	}
	c.insert(t, "n1", id, 2)
	if st := c.nodes["n0"].m.state.Load(); st.ShardLeader[c.shard] != "n0" {
		t.Fatalf("n0 applied the handover; the test needs it not to")
	}
	c.checkRead(t, "n0", id, 2)
}

// A write admitted while n0 led, acknowledged after leadership went to n1
// and came back. The commit round runs at the newest epoch, so the
// handover wait has to hold at acknowledgement too: n1 took a lease while
// it led and may still hold it.
func TestNoStaleReadAfterLeadershipReturns(t *testing.T) {
	c := newLeaseCluster(t)
	ctx := context.Background()
	id := c.ids(1)[0]
	c.insert(t, "n0", id, 1)
	c.waitValue(t, "n1", id, 1)
	c.waitValue(t, "n2", id, 1)

	n0 := c.nodes["n0"].m
	done, err := n0.BeforeWrite(ctx, c.tenant)
	if err != nil {
		t.Fatal(err)
	}

	// Leadership goes to n1, which takes a lease and then stops applying
	// topology, as if cut off from Raft.
	if err := c.raft.node.SetShardLeader(c.shard, "n1"); err != nil {
		t.Fatal(err)
	}
	c.waitLeader(t, "n1", "n1")
	readDone, err := c.nodes["n1"].m.BeforeRead(ctx, c.tenant)
	if err != nil {
		t.Fatal(err)
	}
	readDone()
	c.nodes["n1"].m.holdTopology.Store(true)

	// And back to n0, which finishes the write it admitted earlier.
	if err := c.raft.node.SetShardLeader(c.shard, "n0"); err != nil {
		t.Fatal(err)
	}
	c.waitLeader(t, "n0", "n0")
	e, err := n0.cfg.Store.Engine(c.tenant)
	if err != nil {
		t.Fatal(err)
	}
	if err := e.Insert(uint64(id), []float32{2, 2}, nil); err != nil {
		t.Fatal(err)
	}
	err = n0.AfterWrite(ctx, c.tenant)
	done()
	if err != nil {
		t.Skipf("n0 couldn't confirm the write (%v); nothing to check", err)
	}
	c.checkRead(t, "n1", id, 2)
}

// Porcupine across an unplanned failover: no fence, n0 stops applying
// topology and n1 is promoted while clients read from all three nodes and
// write through n1 and n2. n0 is not cut off from replication, and in
// practice it refuses reads once n1 commits a write, so this checks the
// failover path as a whole; the stale-lease cases are the two tests above.
func TestLinearizableAcrossUnplannedFailover(t *testing.T) {
	c := newLeaseCluster(t)
	keys := c.ids(4)
	for _, k := range keys {
		c.insert(t, "n0", k, 1)
	}
	for _, k := range keys {
		c.waitValue(t, "n1", k, 1)
	}

	// Writes keep committing on n0 while this runs, so n1's progress can
	// be one write stale by the time Raft checks it. Retry with fresh
	// progress, as the health checker would.
	fault := func() {
		c.nodes["n0"].m.holdTopology.Store(true)
		var err error
		for end := time.Now().Add(time.Second); time.Now().Before(end); time.Sleep(10 * time.Millisecond) {
			st := c.raft.State()
			prefixes, ok := c.raft.progress(st, c.shard, "n1")
			if !ok {
				err = errors.New("no progress from n1")
				continue
			}
			if err = c.raft.node.PromoteShard(c.shard, "n1", st.Epochs[c.shard], prefixes); err == nil {
				return
			}
		}
		t.Errorf("promote n1: %v", err)
	}
	history := runFailover(t, c, keys, 6, 3*time.Second, fault)
	if st := c.nodes["n2"].m.State(); st.ShardLeader[c.shard] != "n1" {
		t.Fatalf("the failover never happened: %s leads", st.ShardLeader[c.shard])
	}
	if len(history) < 50 {
		t.Fatalf("only %d ops", len(history))
	}
	res, info := porcupine.CheckOperationsVerbose(kvModel, history, 30*time.Second)
	switch res {
	case porcupine.Unknown:
		t.Fatalf("checker timed out on %d ops", len(history))
	case porcupine.Illegal:
		path := t.TempDir() + "/history.html"
		if porcupine.VisualizePath(kvModel, info, path) == nil {
			t.Logf("history: %s", path)
		}
		t.Fatalf("not linearizable across an unplanned failover (%d ops)", len(history))
	}
	t.Logf("%d ops: linearizable", len(history))
}

// kvInput writes val to key (0 deletes it), or reads key.
type kvInput struct {
	write bool
	key   int
	val   float32
}

type kvOutput struct {
	err bool    // a write that failed may or may not have happened
	val float32 // what a read saw, 0 if absent
}

// kvModel is four registers. Every write stores a value no other write
// uses, so a stale read can't pass as some other write that never
// returned. All four start at 1: the test writes them before the workload.
var kvModel = (&porcupine.NondeterministicModel{
	Init: func() []any { return []any{[4]float32{1, 1, 1, 1}} },
	Step: func(st, in, out any) []any {
		s, i, o := st.([4]float32), in.(kvInput), out.(kvOutput)
		if !i.write {
			if s[i.key] == o.val {
				return []any{s}
			}
			return nil
		}
		next := s
		next[i.key] = i.val
		if o.err {
			return []any{s, next}
		}
		return []any{next}
	},
}).ToModel()

func runFailover(t *testing.T, c *leaseCluster, keys []int, clients int, d time.Duration, fault func()) []porcupine.Operation {
	var (
		mu      sync.Mutex
		history []porcupine.Operation
		wg      sync.WaitGroup
		vals    atomic.Int64
	)
	vals.Store(1)
	deadline := time.Now().Add(d)
	time.AfterFunc(d/3, fault)
	for ci := range clients {
		node := ci % len(c.peers)
		cl := client(t, c.peers[node].API, adminKey)
		wg.Add(1)
		go func() {
			defer wg.Done()
			rng := rand.New(rand.NewSource(int64(ci) + 1))
			for time.Now().Before(deadline) {
				k := rng.Intn(len(keys))
				in := kvInput{key: k}
				id := strconv.Itoa(keys[k])
				ctx, cancel := context.WithTimeout(context.Background(), time.Second)
				call := time.Now().UnixNano()
				var out kvOutput
				var err error
				// Only reads go to n0: its own failed writes would leave
				// uncommitted records, and it refuses reads while it
				// holds those, which hides a stale lease.
				op := rng.Intn(3)
				if node == 0 {
					op = 2
				}
				switch op {
				case 0:
					in.write, in.val = true, float32(vals.Add(1))
					_, err = cl.Insert(ctx, &pb.InsertRequest{Vector: &pb.Vector{Id: id, Values: []float32{in.val, in.val}}})
				case 1:
					in.write = true
					_, err = cl.Delete(ctx, &pb.DeleteRequest{Id: id})
				case 2:
					if node == 0 {
						// n0's router reads live Raft state and would
						// forward this to n1. A node cut off from Raft
						// has a stale view and serves it itself, so read
						// the way its local handler does.
						var done func()
						if done, err = c.nodes["n0"].m.BeforeRead(ctx, c.tenant); err == nil {
							out.val = c.value(t, "n0", keys[k])
							done()
						}
						time.Sleep(time.Millisecond) // keeps the history small enough to check
						break
					}
					var r *pb.GetResponse
					r, err = cl.Get(ctx, &pb.GetRequest{Id: id})
					if status.Code(err) == codes.NotFound {
						err = nil
					} else if err == nil {
						out.val = r.GetVector().GetValues()[0]
					}
				}
				cancel()
				ret := time.Now().UnixNano()
				if err != nil {
					if !in.write || writeoutcome.IsNotStarted(err) {
						continue // it constrains nothing
					}
					out.err, ret = true, math.MaxInt64
				}
				mu.Lock()
				history = append(history, porcupine.Operation{ClientId: ci, Input: in, Call: call, Output: out, Return: ret})
				mu.Unlock()
			}
		}()
	}
	wg.Wait()
	return history
}
