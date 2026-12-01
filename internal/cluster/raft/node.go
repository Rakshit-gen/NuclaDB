package raft

import (
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"sync/atomic"
	"time"

	"github.com/hashicorp/raft"

	"github.com/Rakshit-gen/nucladb/internal/auth"
)

// Node wraps a *raft.Raft instance together with the FSM it drives,
// exposing the small, typed surface the rest of NuclaDB needs — propose a
// topology command, read current state, check leadership — instead of the
// full hashicorp/raft API.
type Node struct {
	id    string
	raft  *raft.Raft
	fsm   *FSM
	logs  raft.LogStore
	snaps raft.SnapshotStore

	proposeTimeout time.Duration
	barrierApplied atomic.Uint64
}

// Deps bundles the raft.NewRaft dependencies so callers can supply either
// the in-memory implementations (tests) or real disk-backed/networked ones
// (production) through the same constructor.
type Deps struct {
	Logs      raft.LogStore
	Stable    raft.StableStore
	Snapshots raft.SnapshotStore
	Transport raft.Transport
	// Timeouts overrides the Raft timers. Zero fields keep the fast test
	// values; a cluster on a real network wants something closer to
	// hashicorp/raft's defaults (1s heartbeat and election, 500ms lease).
	Timeouts Timeouts
}

// Timeouts are the Raft timers a deployment may need to tune.
type Timeouts struct {
	Heartbeat   time.Duration
	Election    time.Duration
	LeaderLease time.Duration
	Commit      time.Duration
	// Propose bounds how long one topology command waits to commit.
	Propose time.Duration
}

func pick(d, fallback time.Duration) time.Duration {
	if d > 0 {
		return d
	}
	return fallback
}

// New constructs a Node around a fresh FSM. It does not form a cluster by
// itself — call Bootstrap once, on exactly one node, to form a new cluster.
func New(id string, deps Deps) (*Node, error) {
	cfg := raft.DefaultConfig()
	cfg.LocalID = raft.ServerID(id)
	// Fast defaults so in-memory test clusters converge and fail over in
	// well under a second. Real deployments set deps.Timeouts.
	t := deps.Timeouts
	cfg.HeartbeatTimeout = pick(t.Heartbeat, 100*time.Millisecond)
	cfg.ElectionTimeout = pick(t.Election, 100*time.Millisecond)
	cfg.LeaderLeaseTimeout = pick(t.LeaderLease, 50*time.Millisecond)
	cfg.CommitTimeout = pick(t.Commit, 10*time.Millisecond)
	// Persist concurrent proposals together. Each caller still waits for its own FSM result.
	cfg.BatchApplyCh = true

	fsm := newFSM()
	r, err := raft.NewRaft(cfg, fsm, deps.Logs, deps.Stable, deps.Snapshots, deps.Transport)
	if err != nil {
		return nil, errors.Join(err, closeStore(deps.Logs))
	}
	return &Node{id: id, raft: r, fsm: fsm, logs: deps.Logs, snaps: deps.Snapshots, proposeTimeout: pick(t.Propose, 2*time.Second)}, nil
}

// Bootstrap forms a new cluster with the given voter servers. Call this
// exactly once, on exactly one of the nodes, listing every node that
// should start as a voter. hashicorp/raft itself safely no-ops repeat or
// late calls (see BootstrapCluster's doc), but that's a safety net, not a
// reason to call it from more than one place.
func (n *Node) Bootstrap(servers []raft.Server) error {
	return n.raft.BootstrapCluster(raft.Configuration{Servers: servers}).Error()
}

// AddVoter adds id (reachable at raftAddr) as a voting member of the Raft
// cluster — this is the actual consensus membership change (who gets a
// vote and receives replicated log entries), distinct from the FSM's
// OpAddNode command, which just records bookkeeping metadata (a node's
// API address, for query routing) that every node agrees on. A newly
// joining node needs both: AddVoter so it participates in Raft, and an
// OpAddNode propose so the cluster knows how to reach its API. Only the
// leader can call this.
func (n *Node) AddVoter(id, raftAddr string, timeout time.Duration) error {
	return n.raft.AddVoter(raft.ServerID(id), raft.ServerAddress(raftAddr), 0, timeout).Error()
}

// RemoveServer removes id from the Raft cluster's voting configuration.
// Only the leader can call this.
func (n *Node) RemoveServer(id string, timeout time.Duration) error {
	return n.raft.RemoveServer(raft.ServerID(id), 0, timeout).Error()
}

// ID returns this node's Raft server ID.
func (n *Node) ID() string { return n.id }

// IsLeader reports whether this node currently believes it is the Raft
// leader. Like any such check in a distributed system, it's a snapshot,
// not a guarantee — leadership can change between this check and a
// subsequent propose, which is why propose surfaces its own error from
// Raft rather than relying on callers to check IsLeader first.
func (n *Node) IsLeader() bool {
	return n.raft.State() == raft.Leader
}

// ConfirmLeadership checks the Raft quorum and verifies that the FSM has
// applied every topology command through the observed commit index.
func (n *Node) ConfirmLeadership() error {
	term := n.raft.CurrentTerm()
	if err := n.raft.VerifyLeader().Error(); err != nil {
		return err
	}
	commit := n.raft.CommitIndex()
	// Commands up to commit are committed; the FSM applies them in memory
	// right after. Waiting for that is much cheaper than a barrier, which
	// is a log entry and a round of fsyncs. A commit index from an earlier
	// term still needs the barrier.
	wait := time.NewTimer(applyWait)
	defer wait.Stop()
	for {
		next := n.fsm.applyNotify()
		if n.commandsApplied(commit, term) && term == n.raft.CurrentTerm() {
			return nil
		}
		if !n.committedInTerm(commit, term) {
			break
		}
		select {
		case <-next:
			continue
		case <-wait.C:
		}
		break
	}
	if err := n.raft.Barrier(n.proposeTimeout).Error(); err != nil {
		return err
	}
	// The completed barrier covers at least the index sampled before it.
	for old := n.barrierApplied.Load(); old < commit && !n.barrierApplied.CompareAndSwap(old, commit); old = n.barrierApplied.Load() {
	}
	return nil
}

// applyWait bounds how long ConfirmLeadership waits for the FSM to apply
// committed commands before it falls back to a barrier.
const applyWait = 50 * time.Millisecond

// committedInTerm reports whether the entry at commit is from term.
func (n *Node) committedInTerm(commit, term uint64) bool {
	var entry raft.Log
	return n.logs.GetLog(commit, &entry) == nil && entry.Term == term
}

// The FSM's index advances on commands only. A committed no-op, barrier,
// or Raft configuration entry does not change the shard topology.
func (n *Node) commandsApplied(commit, term uint64) bool {
	var entry raft.Log
	if err := n.logs.GetLog(commit, &entry); err != nil || entry.Term != term {
		return false
	}
	applied := max(n.fsm.appliedIndex(), n.barrierApplied.Load())
	for index := commit; index > applied; index-- {
		if commit-index >= 32 {
			return false
		}
		if index != commit {
			if err := n.logs.GetLog(index, &entry); err != nil {
				return false
			}
		}
		switch entry.Type {
		case raft.LogNoop, raft.LogBarrier, raft.LogConfiguration:
		default:
			return false
		}
	}
	return true
}

// State returns the FSM's current topology. Safe to call on any node.
func (n *Node) State() State {
	return n.fsm.State()
}

// Peer returns the addresses of one member without copying the routing state.
func (n *Node) Peer(id string) Peer {
	n.fsm.mu.RLock()
	defer n.fsm.mu.RUnlock()
	return n.fsm.state.Peers[id]
}

// ShardServing reports whether node still serves shard at epoch.
func (n *Node) ShardServing(shard int, node string, epoch uint64) bool {
	n.fsm.mu.RLock()
	defer n.fsm.mu.RUnlock()
	st := &n.fsm.state
	return st.ShardLeader[shard] == node && st.Epochs[shard] == epoch && st.Moving[shard] == ""
}

// Subscribe returns a channel that gets a notification after every
// committed topology change this node's FSM applies (see FSM.Subscribe).
func (n *Node) Subscribe() <-chan struct{} {
	return n.fsm.Subscribe()
}

// LeaderCh notifies on this node's own leadership transitions: true when
// it becomes leader, false when it steps down.
func (n *Node) LeaderCh() <-chan bool {
	return n.raft.LeaderCh()
}

// Shutdown stops the local Raft instance and waits for it to finish.
func (n *Node) Shutdown() error {
	err := n.raft.Shutdown().Error()
	return errors.Join(err, closeStore(n.logs))
}

// closeStore closes a disk log store, releasing its file lock so the same
// directory can be opened again in this process. Memory stores have no
// Close.
func closeStore(s raft.LogStore) error {
	if c, ok := s.(io.Closer); ok {
		return c.Close()
	}
	return nil
}

// propose serializes cmd and replicates it through Raft consensus,
// returning once it's committed and applied to this node's own FSM. Only
// the leader can do this; hashicorp/raft's Apply rejects the call on a
// follower with raft.ErrNotLeader, which this method surfaces directly.
func (n *Node) propose(cmd Command) error {
	_, err := n.apply(cmd)
	return err
}

func (n *Node) apply(cmd Command) (any, error) {
	data, err := json.Marshal(cmd)
	if err != nil {
		return nil, err
	}
	future := n.raft.Apply(data, n.proposeTimeout)
	if err := future.Error(); err != nil {
		return nil, err
	}
	resp := future.Response()
	if applyErr, ok := resp.(error); ok {
		return nil, applyErr
	}
	return resp, nil
}

// AddNode proposes adding nodeID (at addr) to the known-nodes set.
func (n *Node) AddNode(nodeID, addr string) error {
	return n.propose(Command{Op: OpAddNode, NodeID: nodeID, Addr: addr})
}

// SetPeer records nodeID's internal addresses.
func (n *Node) SetPeer(nodeID string, p Peer) error {
	return n.propose(Command{Op: OpSetPeer, NodeID: nodeID, Peer: p})
}

// SetDraining marks nodeID as leaving the cluster, or not.
func (n *Node) SetDraining(nodeID string, draining bool) error {
	flag := ""
	if draining {
		flag = "1"
	}
	return n.propose(Command{Op: OpSetDraining, NodeID: nodeID, Addr: flag})
}

// HasOtherMove checks the latest applied fences before starting a new hold.
func (n *Node) HasOtherMove(shard int) bool {
	n.fsm.mu.RLock()
	defer n.fsm.mu.RUnlock()
	for id, target := range n.fsm.state.Moving {
		if id != shard && target != "" {
			return true
		}
	}
	return false
}

// SetMoving marks shardID as being handed to nodeID; "" clears it.
func (n *Node) SetMoving(shardID int, nodeID string) error {
	return n.propose(Command{Op: OpSetMoving, ShardID: shardID, NodeID: nodeID})
}

// SetTenant creates or updates a cluster tenant.
func (n *Node) SetTenant(t TenantSpec) error {
	return n.propose(Command{Op: OpSetTenant, Tenant: &t})
}

// DeleteTenant removes a cluster tenant.
func (n *Node) DeleteTenant(id string) error {
	return n.propose(Command{Op: OpDeleteTenant, NodeID: id})
}

// MutateKeys applies one change to the committed issued-key list.
func (n *Node) MutateKeys(change auth.KeyMutation) (auth.KeySnapshot, error) {
	resp, err := n.apply(Command{Op: OpMutateKeys, KeyMutation: &change})
	if err != nil {
		return auth.KeySnapshot{}, err
	}
	snapshot, ok := resp.(auth.KeySnapshot)
	if !ok {
		return auth.KeySnapshot{}, fmt.Errorf("raft: missing committed key snapshot")
	}
	return snapshot, nil
}

// TransferLeadership hands Raft leadership to another voter.
func (n *Node) TransferLeadership() error {
	return n.raft.LeadershipTransfer().Error()
}

// Synced reports whether this node knows a leader and its State has every
// change in the log entries it holds.
//
// Raft's AppliedIndex alone isn't enough: it moves when entries are handed
// to the FSM, before the FSM has run them, and it counts entries the FSM
// never sees (no-ops, configuration). So this finds the last command in
// the log and checks the FSM ran it, unless the snapshot the FSM was
// restored from already covers it.
func (n *Node) Synced() bool {
	if n.Leader() == "" {
		return false
	}
	last := n.raft.LastIndex()
	if n.raft.AppliedIndex() < last {
		return false
	}
	first, err := n.logs.FirstIndex()
	if err != nil {
		return false
	}
	for i := last; i >= first && i > 0; i-- {
		var l raft.Log
		if err := n.logs.GetLog(i, &l); err != nil {
			return false
		}
		if l.Type != raft.LogCommand {
			continue
		}
		if n.fsm.appliedIndex() >= i {
			return true
		}
		snaps, err := n.snaps.List()
		return err == nil && len(snaps) > 0 && snaps[0].Index >= i
	}
	return true
}

// Leader returns the current Raft leader's id, or "" if none is known.
func (n *Node) Leader() string {
	_, id := n.raft.LeaderWithID()
	return string(id)
}

// RemoveNode proposes removing nodeID from the known-nodes set.
func (n *Node) RemoveNode(nodeID string) error {
	return n.propose(Command{Op: OpRemoveNode, NodeID: nodeID})
}

// SetShardLeader proposes nodeID as the leader of shardID.
func (n *Node) SetShardLeader(shardID int, nodeID string) error {
	return n.propose(Command{Op: OpSetShardLeader, ShardID: shardID, NodeID: nodeID})
}

// AddShardReplica proposes nodeID as a replica of shardID.
func (n *Node) AddShardReplica(shardID int, nodeID string) error {
	return n.propose(Command{Op: OpAddShardReplica, ShardID: shardID, NodeID: nodeID})
}

// RemoveShardReplica proposes removing nodeID as a replica of shardID.
func (n *Node) RemoveShardReplica(shardID int, nodeID string) error {
	return n.propose(Command{Op: OpRemoveShardReplica, ShardID: shardID, NodeID: nodeID})
}

// CommitShard records the durable prefix confirmed by an assigned replica.
func (n *Node) CommitShard(shard int, leader, replica, tenant string, epoch, seq uint64) error {
	return n.propose(Command{Op: OpCommitShard, ShardID: shard, NodeID: leader, Replica: replica, Epoch: epoch, Prefixes: map[string]uint64{tenant: seq}})
}

// PromoteShard checks the candidate against the latest committed prefixes.
func (n *Node) PromoteShard(shard int, node string, epoch uint64, prefixes map[string]uint64) error {
	return n.propose(Command{Op: OpPromoteShard, ShardID: shard, NodeID: node, Epoch: epoch, Prefixes: prefixes})
}
