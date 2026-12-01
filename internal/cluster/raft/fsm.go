// Package raft implements NuclaDB's cluster control plane: which nodes
// exist and which node currently leads each shard, replicated via
// hashicorp/raft so every node agrees on cluster topology even across
// network partitions and node failures.
//
// The shard leader streams vector data directly to its replicas. Raft
// records topology and per-tenant commit watermarks in replica-ack mode,
// so a promotion can verify the candidate covers committed writes.
package raft

import (
	"encoding/json"
	"fmt"
	"io"
	"maps"
	"slices"
	"sync"
	"sync/atomic"

	"github.com/hashicorp/raft"

	"github.com/Rakshit-gen/nucladb/internal/auth"
)

// Op identifies a cluster topology command.
type Op string

const (
	OpAddNode            Op = "add_node"
	OpRemoveNode         Op = "remove_node"
	OpSetShardLeader     Op = "set_shard_leader"
	OpAddShardReplica    Op = "add_shard_replica"
	OpRemoveShardReplica Op = "remove_shard_replica"
	// OpSetPeer records a node's Raft and replication addresses.
	OpSetPeer Op = "set_peer"
	// OpSetDraining marks a node as leaving (Addr "1") or not ("").
	OpSetDraining Op = "set_draining"
	// OpSetMoving marks shardID as being handed to NodeID ("" clears it).
	OpSetMoving Op = "set_moving"
	// OpSetTenant creates or updates the tenant Tenant names.
	OpSetTenant    Op = "set_tenant"
	OpDeleteTenant Op = "delete_tenant"
	// OpSetKeys replaces the issued API keys.
	OpSetKeys      Op = "set_keys"
	OpMutateKeys   Op = "mutate_keys"
	OpCommitShard  Op = "commit_shard"
	OpPromoteShard Op = "promote_shard"
)

// TenantSpec is a cluster tenant's settings, applied to every shard.
type TenantSpec struct {
	ID         string  `json:"id"`
	Dim        int     `json:"dim"`
	Metric     string  `json:"metric"`
	Index      string  `json:"index"`
	Fsync      string  `json:"fsync,omitempty"` // "" means always
	MaxVectors int64   `json:"max_vectors,omitempty"`
	MaxQPS     float64 `json:"max_qps,omitempty"`
}

// Peer is a node's internal addresses.
type Peer struct {
	Raft string `json:"raft"`
	Repl string `json:"repl"`
}

// Command is one topology change, serialized as the payload of a Raft
// log entry.
type Command struct {
	Op          Op                `json:"op"`
	NodeID      string            `json:"node_id,omitempty"`
	Addr        string            `json:"addr,omitempty"`
	ShardID     int               `json:"shard_id,omitempty"`
	Peer        Peer              `json:"peer,omitempty"`
	Tenant      *TenantSpec       `json:"tenant,omitempty"`
	KeyMutation *auth.KeyMutation `json:"key_mutation,omitempty"`
	Keys        []byte            `json:"keys,omitempty"`
	Epoch       uint64            `json:"epoch,omitempty"`
	Replica     string            `json:"replica,omitempty"`
	Prefixes    map[string]uint64 `json:"prefixes,omitempty"`
}

// State is the fully replicated cluster topology: every known node's
// address, and per-shard leader/replica assignment.
type State struct {
	Nodes         map[string]string `json:"nodes"`          // node id -> address
	ShardLeader   map[int]string    `json:"shard_leader"`   // shard id -> leader node id
	ShardReplicas map[int][]string  `json:"shard_replicas"` // shard id -> replica node ids

	Terms     map[int]uint64            `json:"terms,omitempty"`
	Epochs    map[int]uint64            `json:"epochs,omitempty"`
	Committed map[int]map[string]uint64 `json:"committed,omitempty"`

	Peers        map[string]Peer       `json:"peers,omitempty"`    // node id -> internal addresses
	Draining     map[string]bool       `json:"draining,omitempty"` // nodes being removed
	Moving       map[int]string        `json:"moving,omitempty"`   // shard -> node it's being handed to
	Tenants      map[string]TenantSpec `json:"tenants,omitempty"`
	Keys         []byte                `json:"keys,omitempty"` // issued API keys, as auth stores them
	KeysRevision uint64                `json:"keys_revision,omitempty"`
}

func newState() State {
	return State{
		Nodes:         make(map[string]string),
		ShardLeader:   make(map[int]string),
		ShardReplicas: make(map[int][]string),
		Terms:         make(map[int]uint64),
		Epochs:        make(map[int]uint64),
		Committed:     make(map[int]map[string]uint64),
		Peers:         make(map[string]Peer),
		Draining:      make(map[string]bool),
		Moving:        make(map[int]string),
		Tenants:       make(map[string]TenantSpec),
	}
}

func (s State) clone() State {
	out := newState()
	for k, v := range s.Nodes {
		out.Nodes[k] = v
	}
	for k, v := range s.ShardLeader {
		out.ShardLeader[k] = v
	}
	for k, v := range s.ShardReplicas {
		out.ShardReplicas[k] = append([]string(nil), v...)
	}
	maps.Copy(out.Terms, s.Terms)
	maps.Copy(out.Epochs, s.Epochs)
	for shard, prefixes := range s.Committed {
		out.Committed[shard] = maps.Clone(prefixes)
	}
	maps.Copy(out.Peers, s.Peers)
	maps.Copy(out.Draining, s.Draining)
	maps.Copy(out.Moving, s.Moving)
	maps.Copy(out.Tenants, s.Tenants)
	out.Keys = s.Keys
	out.KeysRevision = s.KeysRevision
	return out
}

// FSM applies replicated Commands to an in-memory State. Every node in
// the Raft cluster runs its own FSM; Raft guarantees every node applies
// the same commands in the same order, so every FSM converges to
// identical state without the nodes needing to coordinate directly.
type FSM struct {
	mu          sync.RWMutex
	state       State
	applied     uint64                 // index of the last command Apply ran
	appliedC    chan struct{}          // closed and replaced after every Apply
	beforeApply atomic.Pointer[func()] // tests only: delays Apply
	subscribers []chan struct{}
}

func newFSM() *FSM {
	return &FSM{state: newState(), appliedC: make(chan struct{})}
}

// applyNotify returns a channel closed by the next Apply.
func (f *FSM) applyNotify() <-chan struct{} {
	f.mu.RLock()
	defer f.mu.RUnlock()
	return f.appliedC
}

// Subscribe returns a channel that receives a (coalesced, non-blocking)
// notification after every committed Apply. It's how Cluster learns to
// recompute shard ownership on topology changes without polling: a
// buffered size-1 channel with a non-blocking send means a burst of
// commands collapses to a single pending notification rather than
// backing up, since the only thing that matters to a receiver is "state
// changed, go re-read it" — not how many times.
func (f *FSM) Subscribe() <-chan struct{} {
	ch := make(chan struct{}, 1)
	f.mu.Lock()
	f.subscribers = append(f.subscribers, ch)
	f.mu.Unlock()
	return ch
}

// notifySubscribersLocked must be called with f.mu held.
func (f *FSM) notifySubscribersLocked() {
	for _, ch := range f.subscribers {
		select {
		case ch <- struct{}{}:
		default:
		}
	}
}

// State returns a snapshot copy of the current topology. Safe to call on
// any node, leader or follower — followers' state reflects whatever
// they've applied so far, which may lag the leader by a bounded amount
// under normal operation and further during a partition.
func (f *FSM) State() State {
	f.mu.RLock()
	defer f.mu.RUnlock()
	return f.state.clone()
}

// appliedIndex is the index of the last command Apply ran.
func (f *FSM) appliedIndex() uint64 {
	f.mu.RLock()
	defer f.mu.RUnlock()
	return f.applied
}

// Apply implements raft.FSM. It's only ever invoked by the raft library
// itself, once per committed log entry, in log order.
func (f *FSM) Apply(log *raft.Log) interface{} {
	if hook := f.beforeApply.Load(); hook != nil {
		(*hook)()
	}
	var cmd Command
	if err := json.Unmarshal(log.Data, &cmd); err != nil {
		return err
	}

	f.mu.Lock()
	defer f.mu.Unlock()
	defer f.notifySubscribersLocked() // runs before Unlock (LIFO defers), while the lock's still held
	f.applied = log.Index
	close(f.appliedC)
	f.appliedC = make(chan struct{})

	switch cmd.Op {
	case OpAddNode:
		f.state.Nodes[cmd.NodeID] = cmd.Addr
	case OpRemoveNode:
		delete(f.state.Nodes, cmd.NodeID)
	case OpSetShardLeader:
		f.state.ShardLeader[cmd.ShardID] = cmd.NodeID
		f.state.Terms[cmd.ShardID] = log.Index
		f.state.Epochs[cmd.ShardID] = log.Index
	case OpCommitShard:
		shard := cmd.ShardID
		if f.state.Epochs[shard] != cmd.Epoch || f.state.ShardLeader[shard] != cmd.NodeID ||
			f.state.Moving[shard] != "" || !slices.Contains(f.state.ShardReplicas[shard], cmd.Replica) {
			return fmt.Errorf("shard %d changed assignment before commit", shard)
		}
		for tenant := range cmd.Prefixes {
			if _, exists := f.state.Tenants[tenant]; !exists {
				return fmt.Errorf("tenant %q no longer exists", tenant)
			}
		}
		if f.state.Committed[shard] == nil {
			f.state.Committed[shard] = make(map[string]uint64)
		}
		for tenant, seq := range cmd.Prefixes {
			f.state.Committed[shard][tenant] = max(f.state.Committed[shard][tenant], seq)
		}
	case OpPromoteShard:
		shard := cmd.ShardID
		if f.state.Epochs[shard] != cmd.Epoch || !slices.Contains(f.state.ShardReplicas[shard], cmd.NodeID) {
			return fmt.Errorf("shard %d changed assignment before promotion", shard)
		}
		for tenant, seq := range f.state.Committed[shard] {
			if cmd.Prefixes[tenant] < seq {
				return fmt.Errorf("replica %q lacks the committed prefix of tenant %q", cmd.NodeID, tenant)
			}
		}
		previous := f.state.ShardLeader[shard]
		replicas := slices.DeleteFunc(f.state.ShardReplicas[shard], func(id string) bool { return id == cmd.NodeID })
		if previous != "" && !slices.Contains(replicas, previous) {
			replicas = append(replicas, previous)
		}
		f.state.ShardReplicas[shard] = replicas
		f.state.ShardLeader[shard] = cmd.NodeID
		f.state.Terms[shard] = log.Index
		f.state.Epochs[shard] = log.Index
		delete(f.state.Moving, shard)
	case OpAddShardReplica:
		replicas := f.state.ShardReplicas[cmd.ShardID]
		for _, r := range replicas {
			if r == cmd.NodeID {
				return nil // already present
			}
		}
		f.state.ShardReplicas[cmd.ShardID] = append(replicas, cmd.NodeID)
		f.state.Epochs[cmd.ShardID] = log.Index
	case OpRemoveShardReplica:
		replicas := f.state.ShardReplicas[cmd.ShardID]
		filtered := replicas[:0]
		for _, r := range replicas {
			if r != cmd.NodeID {
				filtered = append(filtered, r)
			}
		}
		f.state.ShardReplicas[cmd.ShardID] = filtered
		f.state.Epochs[cmd.ShardID] = log.Index
	case OpSetPeer:
		f.state.Peers[cmd.NodeID] = cmd.Peer
	case OpSetDraining:
		if cmd.Addr == "" {
			delete(f.state.Draining, cmd.NodeID)
		} else {
			f.state.Draining[cmd.NodeID] = true
		}
	case OpSetMoving:
		if cmd.NodeID == "" {
			delete(f.state.Moving, cmd.ShardID)
		} else {
			f.state.Moving[cmd.ShardID] = cmd.NodeID
		}
	case OpSetTenant:
		if cmd.Tenant != nil {
			f.state.Tenants[cmd.Tenant.ID] = *cmd.Tenant
		}
	case OpDeleteTenant:
		delete(f.state.Tenants, cmd.NodeID)
		for _, prefixes := range f.state.Committed {
			delete(prefixes, cmd.NodeID)
		}
	case OpSetKeys:
		f.state.Keys = cmd.Keys
		f.state.KeysRevision = log.Index
	case OpMutateKeys:
		if cmd.KeyMutation == nil {
			return fmt.Errorf("missing key mutation")
		}
		keys, err := auth.ApplyKeyMutation(f.state.Keys, *cmd.KeyMutation)
		if err != nil {
			return err
		}
		f.state.Keys = keys
		f.state.KeysRevision = log.Index
		return auth.KeySnapshot{Data: keys, Revision: log.Index}
	}
	return nil
}

// Snapshot implements raft.FSM: a point-in-time copy of the state for
// Raft's own log-compaction snapshotting (distinct from, and much
// smaller than, internal/storage/segment's vector-graph snapshots — this
// one is just cluster topology, at most a few KB even at scale).
func (f *FSM) Snapshot() (raft.FSMSnapshot, error) {
	return &fsmSnapshot{state: f.State()}, nil
}

// Restore implements raft.FSM, rebuilding state from a prior Snapshot.
func (f *FSM) Restore(rc io.ReadCloser) error {
	defer func() { _ = rc.Close() }()
	var s State
	if err := json.NewDecoder(rc).Decode(&s); err != nil {
		return err
	}
	if s.Nodes == nil {
		s.Nodes = make(map[string]string)
	}
	if s.ShardLeader == nil {
		s.ShardLeader = make(map[int]string)
	}
	if s.ShardReplicas == nil {
		s.ShardReplicas = make(map[int][]string)
	}
	fresh := newState()
	if s.Terms == nil {
		s.Terms = fresh.Terms
	}
	if s.Epochs == nil {
		s.Epochs = fresh.Epochs
	}
	if s.Committed == nil {
		s.Committed = fresh.Committed
	}
	if s.Peers == nil {
		s.Peers = fresh.Peers
	}
	if s.Draining == nil {
		s.Draining = fresh.Draining
	}
	if s.Moving == nil {
		s.Moving = fresh.Moving
	}
	if s.Tenants == nil {
		s.Tenants = fresh.Tenants
	}
	f.mu.Lock()
	f.state = s
	f.notifySubscribersLocked()
	f.mu.Unlock()
	return nil
}

type fsmSnapshot struct {
	state State
}

func (s *fsmSnapshot) Persist(sink raft.SnapshotSink) error {
	err := json.NewEncoder(sink).Encode(s.state)
	if err != nil {
		_ = sink.Cancel()
		return err
	}
	return sink.Close()
}

func (s *fsmSnapshot) Release() {}
