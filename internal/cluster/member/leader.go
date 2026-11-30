package member

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log"
	"maps"
	"slices"
	"time"

	"github.com/Rakshit-gen/nucladb/internal/auth"
	"github.com/Rakshit-gen/nucladb/internal/cluster/raft"
	"github.com/Rakshit-gen/nucladb/internal/cluster/ring"
	"github.com/Rakshit-gen/nucladb/internal/cluster/router"
	"github.com/Rakshit-gen/nucladb/internal/engine"
)

// Requests the Raft leader carries out for other nodes.
const (
	opJoin         = "join"
	opLeave        = "leave"
	opSetTenant    = "set-tenant"
	opDeleteTenant = "delete-tenant"
	opMutateKeys   = "mutate-keys"
	// opFence goes to a shard's leader, not the Raft leader (see
	// Member.fenceLocal).
	opFence = "fence"
)

type joinRequest struct {
	ID, Raft, API, Repl string
}

type tenantRequest struct {
	Spec   raft.TenantSpec
	Create bool // fail if the tenant exists
	Update bool // fail if it doesn't
}

var (
	errTenantExists  = errors.New("member: tenant already exists")
	errTenantMissing = errors.New("member: tenant not found")
)

type shardCommit struct {
	Shard                   int
	Leader, Replica, Tenant string
	Epoch, Seq              uint64
}

func (m *Member) handleLeader(op string, payload []byte) ([]byte, error) {
	switch op {
	case "commit-shard":
		var commit shardCommit
		if err := json.Unmarshal(payload, &commit); err != nil {
			return nil, err
		}
		return nil, m.node.CommitShard(commit.Shard, commit.Leader, commit.Replica, commit.Tenant, commit.Epoch, commit.Seq)
	case "confirm-shard-leader":
		var check struct {
			Shard int
			Node  string
			Epoch uint64
		}
		if err := json.Unmarshal(payload, &check); err != nil {
			return nil, err
		}
		if err := m.node.ConfirmLeadership(); err != nil {
			return nil, err
		}
		st := m.node.State()
		if st.ShardLeader[check.Shard] != check.Node || st.Epochs[check.Shard] != check.Epoch || st.Moving[check.Shard] != "" {
			return nil, fmt.Errorf("member: shard %d is no longer serving on %s", check.Shard, check.Node)
		}
		return nil, nil
	case opJoin:
		var j joinRequest
		if err := json.Unmarshal(payload, &j); err != nil {
			return nil, err
		}
		if j.ID == "" || j.Raft == "" || j.API == "" || j.Repl == "" {
			return nil, errors.New("member: join needs an id and three addresses")
		}
		if err := m.node.AddVoter(j.ID, j.Raft, 10*time.Second); err != nil {
			return nil, err
		}
		if err := m.node.SetPeer(j.ID, raft.Peer{Raft: j.Raft, Repl: j.Repl}); err != nil {
			return nil, err
		}
		return nil, m.node.AddNode(j.ID, j.API)
	case opLeave:
		var id string
		if err := json.Unmarshal(payload, &id); err != nil {
			return nil, err
		}
		if _, ok := m.node.State().Nodes[id]; !ok {
			return nil, fmt.Errorf("member: no node %q", id)
		}
		return nil, m.node.SetDraining(id, true)
	case opSetTenant:
		var t tenantRequest
		if err := json.Unmarshal(payload, &t); err != nil {
			return nil, err
		}
		_, exists := m.node.State().Tenants[t.Spec.ID]
		switch {
		case t.Create && exists:
			return nil, errTenantExists
		case t.Update && !exists:
			return nil, errTenantMissing
		}
		return nil, m.node.SetTenant(t.Spec)
	case opDeleteTenant:
		var id string
		if err := json.Unmarshal(payload, &id); err != nil {
			return nil, err
		}
		if _, ok := m.node.State().Tenants[id]; !ok {
			return nil, errTenantMissing
		}
		return nil, m.node.DeleteTenant(id)
	case opMutateKeys:
		var change auth.KeyMutation
		if err := json.Unmarshal(payload, &change); err != nil {
			return nil, err
		}
		snapshot, err := m.node.MutateKeys(change)
		if errors.Is(err, auth.ErrUnknownKeyID) {
			return nil, nil // an empty successful reply means the key did not exist
		}
		if err != nil {
			return nil, err
		}
		return json.Marshal(snapshot)
	}
	return nil, fmt.Errorf("member: unknown request %q", op)
}

// leaderLoop runs converge on the Raft leader once per interval.
func (m *Member) leaderLoop(ctx context.Context) {
	tick := time.NewTicker(m.interval)
	defer tick.Stop()
	for {
		if m.node.IsLeader() {
			if err := m.converge(ctx); err != nil && ctx.Err() == nil {
				log.Printf("member: arranging shards: %v", err)
			}
		}
		select {
		case <-ctx.Done():
			return
		case <-tick.C:
		}
	}
}

// converge moves the cluster one step toward every shard being led and
// copied by the nodes the hash ring picks from the live nodes. Copies are
// added before any are dropped, and leadership moves only to a node that
// has caught up while writes to the shard are held, so a move loses no
// confirmed write.
func (m *Member) converge(ctx context.Context) error {
	st := m.node.State()
	// The bootstrap peers are written once, while the cluster is new: the
	// default tenant goes in last and marks that done. Seeding them again
	// later would bring back a node that has since left.
	_, seeded := st.Tenants[engine.DefaultTenant]
	for _, p := range m.cfg.Peers {
		if seeded {
			break
		}
		if st.Nodes[p.ID] != p.API {
			if err := m.node.AddNode(p.ID, p.API); err != nil {
				return err
			}
		}
		if st.Peers[p.ID] != (raft.Peer{Raft: p.Raft, Repl: p.Repl}) {
			if err := m.node.SetPeer(p.ID, raft.Peer{Raft: p.Raft, Repl: p.Repl}); err != nil {
				return err
			}
		}
	}
	if !seeded {
		d := m.cfg.Default
		if err := m.node.SetTenant(raft.TenantSpec{ID: engine.DefaultTenant, Dim: d.Dim, Metric: d.Metric, Index: d.Index}); err != nil {
			return err
		}
	}
	st = m.node.State()

	failures := m.checker.Failures()
	downAfter := int(m.cfg.DownAfter / m.interval)
	r := ring.New(m.cfg.Shards, 64)
	live := 0
	for id := range st.Nodes {
		if st.Draining[id] || failures[id] >= max(downAfter, 1) {
			continue
		}
		r.AddNode(id)
		live++
	}
	if live == 0 {
		return nil
	}
	rf := min(m.cfg.ReplicationFactor, live)

	for shard := range m.cfg.Shards {
		if ctx.Err() != nil {
			return nil
		}
		desired, err := r.OwnersOf(shard, rf)
		if err != nil || len(desired) == 0 {
			continue
		}
		if err := m.convergeShard(ctx, st, shard, desired, failures); err != nil {
			return fmt.Errorf("shard %d: %w", shard, err)
		}
	}
	return m.removeDrained(m.node.State())
}

func (m *Member) convergeShard(ctx context.Context, st raft.State, shard int, desired []string, failures map[string]int) error {
	leader := st.ShardLeader[shard]
	replicas := st.ShardReplicas[shard]
	if leader == "" {
		if err := m.node.SetShardLeader(shard, desired[0]); err != nil {
			return err
		}
		for _, id := range desired[1:] {
			if err := m.node.AddShardReplica(shard, id); err != nil {
				return err
			}
		}
		return nil
	}
	if failures[leader] > 0 {
		return nil // the health checker fails it over if it stays down
	}

	// 0. Writes wait for a replica to confirm them, so a shard whose every
	// replica is down takes no writes. Copy it to a healthy node now, not
	// after DownAfter. Step 3 drops the extra copy once the ring's own
	// picks have caught up again.
	if len(replicas) > 0 && !slices.ContainsFunc(replicas, func(id string) bool { return !m.checker.IsDown(id) }) {
		for _, id := range slices.Sorted(maps.Keys(st.Nodes)) {
			if id != leader && !slices.Contains(replicas, id) && !st.Draining[id] && failures[id] == 0 {
				return m.node.AddShardReplica(shard, id)
			}
		}
	}

	// 1. Every node meant to hold the shard gets a copy first.
	added := false
	for _, id := range desired {
		if id != leader && !slices.Contains(replicas, id) {
			if err := m.node.AddShardReplica(shard, id); err != nil {
				return err
			}
			added = true
		}
	}
	if added {
		return nil
	}

	// 2. Hand leadership over: hold writes, wait until the new leader has
	// everything the old one has, then switch.
	if target := desired[0]; target != leader {
		if st.Moving[shard] == leader {
			// The previous plan fenced replica removal. The new plan
			// needs a leadership transfer, so release that hold first.
			return m.node.SetMoving(shard, "")
		}
		// Not to a node that is failing health checks: the move holds the
		// shard's writes until the target catches up, which a dead node
		// never does. It moves once the node answers again.
		if failures[target] > 0 {
			if st.Moving[shard] != "" {
				return m.node.SetMoving(shard, "")
			}
			return nil
		}
		if st.Moving[shard] != target {
			// The move holds writes until the target has everything, so
			// start it only when little is left: a node back from a long
			// outage catches up first, with writes flowing.
			lead, ok1 := m.progress(st, shard, leader)
			next, ok2 := m.progress(st, shard, target)
			if !ok1 || !ok2 || !within(next, lead, moveLag) {
				return nil
			}
			// One shard at a time: each hold waits on its own fence, and
			// holds started together would wait on each other's turn.
			if m.node.HasOtherMove(shard) {
				return nil
			}
			return m.node.SetMoving(shard, target)
		}
		// The old leader fences the shard: no write lands there after
		// lead. Then wait for the target to hold exactly that.
		lead, err := m.fence(ctx, st, shard, leader)
		if err != nil {
			// Moving refuses the shard's writes, so don't leave it set
			// while the fence keeps failing. The move starts over later.
			log.Printf("member: shard %d: fence on %s failed: %v; letting writes through and trying later", shard, leader, err)
			return m.node.SetMoving(shard, "")
		}
		deadline := time.Now().Add(m.interval)
		for {
			next, ok := m.progress(st, shard, target)
			if ok && maps.Equal(next, lead) {
				break
			}
			if time.Now().After(deadline) || ctx.Err() != nil {
				// Don't hold writes while it catches up; start over
				// once it's close again.
				log.Printf("member: shard %d: %s didn't catch up within %s of the hold; letting writes through and trying later", shard, target, m.interval)
				return m.node.SetMoving(shard, "")
			}
			time.Sleep(10 * time.Millisecond)
		}
		// Change leadership and retain the old leader as a replica atomically.
		return m.node.PromoteShard(shard, target, st.Epochs[shard], lead)
	}
	if st.Moving[shard] != "" && st.Moving[shard] != leader {
		return m.node.SetMoving(shard, "")
	}

	// 3. Drop copies the ring no longer wants, once the wanted ones have
	// caught up with the leader.
	var extra []string
	for _, id := range replicas {
		if !slices.Contains(desired, id) {
			extra = append(extra, id)
		}
	}
	if len(extra) == 0 {
		if st.Moving[shard] == leader {
			return m.node.SetMoving(shard, "")
		}
		return nil
	}
	if st.Moving[shard] != leader {
		if m.node.HasOtherMove(shard) {
			return nil
		}
		lead, ok := m.progress(st, shard, leader)
		if !ok {
			return nil
		}
		for _, id := range desired[1:] {
			got, ok := m.progress(st, shard, id)
			if !ok || !within(got, lead, moveLag) {
				return nil
			}
		}
		return m.node.SetMoving(shard, leader)
	}
	lead, err := m.fence(ctx, st, shard, leader)
	if err != nil {
		return m.node.SetMoving(shard, "")
	}
	for _, id := range desired[1:] {
		got, ok := m.progress(st, shard, id)
		if !ok || !caughtUp(got, lead) {
			return m.node.SetMoving(shard, "")
		}
	}
	for _, id := range extra {
		if err := m.node.RemoveShardReplica(shard, id); err != nil {
			return err
		}
	}
	return m.node.SetMoving(shard, "")
}

// moveLag is how many writes per tenant a handover target may be behind
// when the move starts holding writes. A replica applies writes at index
// insert speed, a millisecond or more each on a busy node, so this keeps
// the hold well under a second.
const moveLag = 64

// within reports whether got is at most lag writes behind lead in every
// tenant.
func within(got, lead map[string]uint64, lag uint64) bool {
	for t, seq := range lead {
		if got[t]+lag < seq {
			return false
		}
	}
	return true
}

func caughtUp(got, lead map[string]uint64) bool { return within(got, lead, 0) }

// progress asks nodeID how far each tenant's copy of shard has got. It
// fails for a copy that isn't in step with the shard's leader (see
// replication.Client.CurrentProgress): a restarted old leader can hold
// writes that never replicated, and its sequence can match the leader's
// with different records behind it.
func (m *Member) progress(st raft.State, shard int, nodeID string) (map[string]uint64, bool) {
	addr := st.Peers[nodeID].Repl
	if addr == "" {
		return nil, false
	}
	out := map[string]uint64{}
	for id := range st.Tenants {
		ctx, cancel := context.WithTimeout(context.Background(), m.interval)
		seq, err := m.client.CurrentProgress(ctx, addr, router.ShardTenant(id, shard))
		cancel()
		if err != nil {
			return nil, false
		}
		out[id] = seq
	}
	return out, true
}

// fence asks shard's leader to stop taking writes to it and say where
// each tenant's copy ended (see Member.fenceLocal).
func (m *Member) fence(ctx context.Context, st raft.State, shard int, leader string) (map[string]uint64, error) {
	addr := st.Peers[leader].Repl
	if addr == "" {
		return nil, fmt.Errorf("member: no address for %s", leader)
	}
	payload, err := json.Marshal(shard)
	if err != nil {
		return nil, err
	}
	ctx, cancel := context.WithTimeout(ctx, 2*m.interval)
	defer cancel()
	reply, err := m.client.Request(ctx, addr, opFence, payload)
	if err != nil {
		return nil, err
	}
	var lead map[string]uint64
	return lead, json.Unmarshal(reply, &lead)
}

// removeDrained takes nodes that are leaving and hold no shard out of the
// cluster.
func (m *Member) removeDrained(st raft.State) error {
	for id := range st.Draining {
		holds := false
		for shard := range m.cfg.Shards {
			holds = holds || st.ShardLeader[shard] == id || slices.Contains(st.ShardReplicas[shard], id)
		}
		if holds {
			continue
		}
		if id == m.cfg.Self.ID {
			// The leader can't remove itself cleanly; hand Raft
			// leadership away first and let the next leader do it.
			return m.node.TransferLeadership()
		}
		// The node list first, while the node still gets Raft's log and so
		// learns it has left; Raft membership after. Draining stays set
		// until both are done, so a failed step is tried again.
		if _, ok := st.Nodes[id]; ok {
			if err := m.node.RemoveNode(id); err != nil {
				return err
			}
		}
		if err := m.node.RemoveServer(id, 10*time.Second); err != nil {
			return err
		}
		if err := m.node.SetDraining(id, false); err != nil {
			return err
		}
		log.Printf("member: %s left the cluster", id)
	}
	return nil
}
