package member

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log"
	"slices"
	"strconv"
	"strings"
	"time"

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
	opSetKeys      = "set-keys"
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

func (m *Member) handleLeader(op string, payload []byte) ([]byte, error) {
	switch op {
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
	case opSetKeys:
		var b []byte
		if err := json.Unmarshal(payload, &b); err != nil {
			return nil, err
		}
		return nil, m.node.SetKeys(b)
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
		} else {
			clear(m.moveSamples)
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
	return m.removeDrained(st)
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
		if st.Moving[shard] != target {
			delete(m.moveSamples, shard)
			return m.node.SetMoving(shard, target)
		}
		lead, ok1 := m.progressString(st, shard, leader)
		next, ok2 := m.progressString(st, shard, target)
		if !ok1 || !ok2 || lead != next {
			delete(m.moveSamples, shard)
			return nil
		}
		// Two equal readings a tick apart: the old leader has applied the
		// hold and no write slipped in between.
		if m.moveSamples[shard] != lead {
			m.moveSamples[shard] = lead
			return nil
		}
		delete(m.moveSamples, shard)
		// The old leader becomes a replica before it stops leading: a node
		// that is briefly neither deletes its copy, leaving one full copy
		// until it has streamed everything back.
		if err := m.node.AddShardReplica(shard, leader); err != nil {
			return err
		}
		if err := m.node.SetShardLeader(shard, target); err != nil {
			return err
		}
		if err := m.node.RemoveShardReplica(shard, target); err != nil {
			return err
		}
		return m.node.SetMoving(shard, "")
	}
	if st.Moving[shard] != "" {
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
		return nil
	}
	lead, ok := m.progress(st, shard, leader)
	if !ok {
		return nil
	}
	for _, id := range desired[1:] {
		got, ok := m.progress(st, shard, id)
		if !ok || !caughtUp(got, lead) {
			return nil
		}
	}
	for _, id := range extra {
		if err := m.node.RemoveShardReplica(shard, id); err != nil {
			return err
		}
	}
	return nil
}

// caughtUp reports whether a new copy has every write the leader had when
// lead was read. An old copy is dropped only then: until the new one holds
// a write, the old one may be its only confirmed copy besides the leader.
// Known limit: a write the old copy confirms between that reading and the
// drop is on the new copy only once it streams there; a leader lost in
// that gap (milliseconds) can lose it.
func caughtUp(got, lead map[string]uint64) bool {
	for t, seq := range lead {
		if got[t] < seq {
			return false
		}
	}
	return true
}

// progress asks nodeID how far each tenant's copy of shard has got.
func (m *Member) progress(st raft.State, shard int, nodeID string) (map[string]uint64, bool) {
	addr := st.Peers[nodeID].Repl
	if addr == "" {
		return nil, false
	}
	out := map[string]uint64{}
	for id := range st.Tenants {
		ctx, cancel := context.WithTimeout(context.Background(), m.interval)
		seq, err := m.client.Progress(ctx, addr, router.ShardTenant(id, shard))
		cancel()
		if err != nil {
			return nil, false
		}
		out[id] = seq
	}
	return out, true
}

// progressString is progress in a form two readings compare with ==.
func (m *Member) progressString(st raft.State, shard int, nodeID string) (string, bool) {
	p, ok := m.progress(st, shard, nodeID)
	if !ok {
		return "", false
	}
	ids := make([]string, 0, len(p))
	for id := range p {
		ids = append(ids, id)
	}
	slices.Sort(ids)
	var b strings.Builder
	for _, id := range ids {
		b.WriteString(id + "=" + strconv.FormatUint(p[id], 10) + ";")
	}
	return b.String(), true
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
