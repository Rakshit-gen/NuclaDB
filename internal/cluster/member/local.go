package member

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log"
	"slices"
	"sync"
	"time"

	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	"github.com/Rakshit-gen/nucladb/internal/cluster/raft"
	"github.com/Rakshit-gen/nucladb/internal/cluster/router"
	"github.com/Rakshit-gen/nucladb/internal/engine"
)

// shardQuota is a tenant's quota for one shard. Vectors spread evenly by
// id hash, so each shard gets its share plus a quarter for unevenness;
// searches reach every shard once, so each shard keeps the full rate.
func shardQuota(t raft.TenantSpec, shards int) engine.Quota {
	q := engine.Quota{MaxQPS: t.MaxQPS}
	if t.MaxVectors > 0 {
		q.MaxVectors = max(1, (t.MaxVectors*5/4+int64(shards)-1)/int64(shards))
	}
	return q
}

// localLoop keeps this node's shard tenants, followers and API keys in
// step with the cluster state.
func (m *Member) localLoop(ctx context.Context) {
	type follower struct {
		addr   string
		cancel context.CancelFunc
	}
	following := map[string]follower{}
	applied := map[string]raft.TenantSpec{}
	member := false
	defer func() {
		for _, f := range following {
			f.cancel()
		}
	}()
	topology := map[int]string{}
	changes := m.node.Subscribe()
	tick := time.NewTicker(m.interval)
	defer tick.Stop()
	for {
		// Synced before State: read the other way round, the state can be
		// from partway through a log replay that has finished by the time
		// Synced is asked.
		synced := m.node.Synced()
		st := m.node.State()
		m.state.Store(&st)
		m.syncKeys(st)
		self := m.cfg.Self.ID
		if _, in := st.Nodes[self]; in != member {
			if member = in; !in {
				log.Printf("member: %s has left the cluster and can be stopped", self)
			}
		}

		for shard := range m.cfg.Shards {
			t := fmt.Sprintf("leader %s, replicas %v", st.ShardLeader[shard], st.ShardReplicas[shard])
			if st.Moving[shard] != "" {
				t += ", moving to " + st.Moving[shard]
			}
			if topology[shard] != t {
				topology[shard] = t
				log.Printf("member: shard %d: %s", shard, t)
			}
		}

		wanted := map[string]bool{}
		for _, t := range st.Tenants {
			for shard := range m.cfg.Shards {
				name := router.ShardTenant(t.ID, shard)
				leader := st.ShardLeader[shard]
				isLeader := leader == self
				isReplica := slices.Contains(st.ShardReplicas[shard], self)
				if !isLeader && !isReplica {
					continue
				}
				wanted[name] = true
				if applied[name] != t {
					if err := m.ensureTenant(name, t); err != nil {
						log.Printf("member: %s: %v", name, err)
						continue
					}
					applied[name] = t
				}

				addr := ""
				// A node can be listed as both for a moment while a shard
				// changes hands; it leads then, and follows no one.
				if isReplica && !isLeader && leader != "" {
					addr = st.Peers[leader].Repl
				}
				if f, ok := following[name]; ok && f.addr != addr {
					f.cancel()
					delete(following, name)
				}
				if _, ok := following[name]; !ok && addr != "" {
					fctx, cancel := context.WithCancel(ctx)
					following[name] = follower{addr: addr, cancel: cancel}
					// Following can replace this copy from a snapshot,
					// restarting its sequence numbers below acks it got
					// as a leader. Not reset on becoming leader: the
					// replica's first ack can arrive before this loop
					// sees the change, and without new writes no other
					// ack would come.
					m.acks.reset(name)
					go m.follow(fctx, name, addr)
				}
			}
		}
		for name, f := range following {
			if !wanted[name] {
				f.cancel()
				delete(following, name)
			}
		}
		// Drop copies this node no longer holds, but only once its view
		// of the cluster is complete: a node still replaying its Raft log
		// would otherwise see a tenant or role it hasn't applied yet as
		// gone.
		if synced && len(st.Tenants) > 0 && allLed(st, m.cfg.Shards) {
			for id := range m.cfg.Store.AllStats() {
				if router.IsShardTenant(id) && !wanted[id] {
					log.Printf("member: dropping %s, which this node no longer holds", id)
					if err := m.cfg.Store.DeleteTenant(id); err != nil && !errors.Is(err, engine.ErrTenantNotFound) {
						log.Printf("member: dropping %s: %v", id, err)
					}
					delete(applied, id)
					m.acks.reset(id)
				}
			}
		}
		select {
		case <-ctx.Done():
			return
		case <-changes:
		case <-tick.C:
		}
	}
}

// allLed reports whether every shard has a leader. A state where one
// doesn't is a new cluster or a log replayed only partway, and no copy is
// dropped on its word.
func allLed(st raft.State, shards int) bool {
	for shard := range shards {
		if st.ShardLeader[shard] == "" {
			return false
		}
	}
	return true
}

// ensureTenant creates name with t's settings, or updates its quota.
func (m *Member) ensureTenant(name string, t raft.TenantSpec) error {
	q := shardQuota(t, m.cfg.Shards)
	err := m.cfg.Store.CreateTenantWithIndex(name, q, engine.IndexSpec{Dim: t.Dim, Metric: t.Metric, Index: t.Index, Fsync: t.Fsync})
	if errors.Is(err, engine.ErrTenantExists) {
		return m.cfg.Store.SetQuota(name, q)
	}
	return err
}

// follow streams name from addr until ctx ends, reconnecting after
// errors.
func (m *Member) follow(ctx context.Context, name, addr string) {
	e, err := m.cfg.Store.Engine(name)
	if err != nil {
		log.Printf("member: %s: %v", name, err)
		return
	}
	for ctx.Err() == nil {
		start := time.Now()
		err := m.client.FollowReady(ctx, addr, name, e, func() {
			m.current.Store(name, addr)
			log.Printf("member: %s in step with %s at seq %d after %s", name, addr, e.LastSeq(), time.Since(start).Round(time.Millisecond))
		})
		m.current.CompareAndDelete(name, addr)
		if err != nil && ctx.Err() == nil {
			log.Printf("member: following %s at %s: %v", name, addr, err)
		}
		select {
		case <-ctx.Done():
		case <-time.After(m.interval):
		}
	}
}

// ShardOf implements grpcapi.Cluster.
func (m *Member) ShardOf(tenantID string) (string, bool) {
	t, _, ok := router.ParseShardTenant(tenantID)
	return t, ok
}

// BeforeWrite implements grpcapi.Cluster: only a shard's leader takes
// writes, and not while the shard is being handed to another node.
func (m *Member) BeforeWrite(tenantID string) (func(), error) {
	_, shard, ok := router.ParseShardTenant(tenantID)
	if !ok {
		return func() {}, nil
	}
	g := m.gate(tenantID)
	g.RLock()
	st := m.state.Load()
	if st == nil || st.ShardLeader[shard] != m.cfg.Self.ID {
		g.RUnlock()
		// Unavailable, not FailedPrecondition: it clears once the caller
		// finds the new leader, and FailedPrecondition means it won't.
		return nil, status.Errorf(codes.Unavailable, "this node doesn't lead shard %d", shard)
	}
	if st.Moving[shard] != "" {
		g.RUnlock()
		return nil, status.Errorf(codes.Unavailable, "shard %d is moving to %s", shard, st.Moving[shard])
	}
	return g.RUnlock, nil
}

func (m *Member) gate(name string) *sync.RWMutex {
	g, _ := m.gates.LoadOrStore(name, new(sync.RWMutex))
	return g.(*sync.RWMutex)
}

// fenceLocal runs on a shard's leader during a handover. Once this node
// sees the shard as moving, it waits for every write it already admitted
// to apply, then reports each tenant's last sequence: no write lands
// after that until the move ends.
func (m *Member) fenceLocal(ctx context.Context, payload []byte) ([]byte, error) {
	var shard int
	if err := json.Unmarshal(payload, &shard); err != nil {
		return nil, err
	}
	ctx, cancel := context.WithTimeout(ctx, m.interval)
	defer cancel()
	var st *raft.State
	for {
		st = m.state.Load()
		if st != nil && st.ShardLeader[shard] != m.cfg.Self.ID {
			return nil, fmt.Errorf("member: fence: this node doesn't lead shard %d", shard)
		}
		if st != nil && st.Moving[shard] != "" {
			break
		}
		select {
		case <-ctx.Done():
			return nil, fmt.Errorf("member: fence: shard %d isn't moving here yet", shard)
		case <-time.After(10 * time.Millisecond):
		}
	}
	out := map[string]uint64{}
	for id := range st.Tenants {
		name := router.ShardTenant(id, shard)
		g := m.gate(name)
		g.Lock()
		g.Unlock() // only waiting out the writes holding it
		e, err := m.cfg.Store.Engine(name)
		if err != nil {
			return nil, err
		}
		out[id] = e.LastSeq()
	}
	return json.Marshal(out)
}

// AfterWrite implements grpcapi.Cluster: with AckReplica, it waits until
// a replica has the write on disk.
func (m *Member) AfterWrite(ctx context.Context, tenantID string) error {
	return m.confirmed(ctx, tenantID, "the write is on shard %d's leader, but no replica confirmed it within %s; retrying it is safe")
}

// BeforeRead refuses a read of a shard this node doesn't lead and, with
// writes confirmed by a replica, returns once every write applied here
// is confirmed. Without that wait a read could see a write that is still
// unconfirmed, which a failover can lose: the key would appear, then
// vanish with no delete.
// Known limit: a leader cut off from Raft that hasn't learned it was
// replaced can still serve reads of what it has; reads don't check in
// with a quorum.
func (m *Member) BeforeRead(ctx context.Context, tenantID string) error {
	_, shard, ok := router.ParseShardTenant(tenantID)
	if !ok {
		return nil
	}
	if st := m.state.Load(); st == nil || st.ShardLeader[shard] != m.cfg.Self.ID {
		return status.Errorf(codes.Unavailable, "this node doesn't lead shard %d", shard)
	}
	return m.confirmed(ctx, tenantID, "shard %d's leader holds writes no replica confirmed within %s; try again")
}

// confirmed waits until a replica has every write applied to tenantID,
// when writes need that. msg formats the error with the shard and the
// timeout.
func (m *Member) confirmed(ctx context.Context, tenantID, msg string) error {
	_, shard, ok := router.ParseShardTenant(tenantID)
	if !ok || m.cfg.WriteAck == AckLeader {
		return nil
	}
	if st := m.state.Load(); st == nil || len(st.ShardReplicas[shard]) == 0 {
		return nil // nothing to copy to, as with a replication factor of 1
	}
	e, err := m.cfg.Store.Engine(tenantID)
	if err != nil {
		return err
	}
	ctx, cancel := context.WithTimeout(ctx, m.cfg.AckTimeout)
	defer cancel()
	seq := e.LastSeq()
	if !m.acks.wait(ctx, tenantID, seq) {
		log.Printf("member: %s: no replica confirmed seq %d within %s (best confirmed: %d)", tenantID, seq, m.cfg.AckTimeout, m.acks.get(tenantID))
		return status.Errorf(codes.Unavailable, msg, shard, m.cfg.AckTimeout)
	}
	return nil
}

// ackTracker holds the highest sequence any follower has confirmed, per
// shard tenant.
type ackTracker struct {
	mu    sync.Mutex
	acked map[string]uint64
	wake  chan struct{}
}

func newAckTracker() *ackTracker {
	return &ackTracker{acked: map[string]uint64{}, wake: make(chan struct{})}
}

func (a *ackTracker) ack(name string, seq uint64) {
	a.mu.Lock()
	defer a.mu.Unlock()
	if seq > a.acked[name] {
		a.acked[name] = seq
		close(a.wake)
		a.wake = make(chan struct{})
	}
}

// reset forgets name's acks: after a resync or a drop its sequence
// numbers can restart below them.
func (a *ackTracker) reset(name string) {
	a.mu.Lock()
	delete(a.acked, name)
	a.mu.Unlock()
}

func (a *ackTracker) get(name string) uint64 {
	a.mu.Lock()
	defer a.mu.Unlock()
	return a.acked[name]
}

func (a *ackTracker) wait(ctx context.Context, name string, seq uint64) bool {
	for {
		a.mu.Lock()
		done, wake := a.acked[name] >= seq, a.wake
		a.mu.Unlock()
		if done {
			return true
		}
		select {
		case <-ctx.Done():
			return false
		case <-wake:
		}
	}
}

// keyStore keeps issued API keys in Raft (see auth.Store).
type keyStore struct{ m *Member }

func (k keyStore) Load() ([]byte, error) { return k.m.node.State().Keys, nil }

func (k keyStore) Save(b []byte) error {
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	_, err := k.m.toLeader(ctx, opSetKeys, b)
	return err
}

// syncKeys reloads issued keys when another node changed them.
func (m *Member) syncKeys(st raft.State) {
	if m.cfg.Keys == nil || (m.keysSeen != nil && string(st.Keys) == string(m.keysSeen)) {
		return
	}
	if err := m.cfg.Keys.IssuedIn(keyStore{m}); err != nil {
		log.Printf("member: loading issued API keys: %v", err)
		return
	}
	m.keysSeen = append([]byte{}, st.Keys...)
	if m.keysSeen == nil {
		m.keysSeen = []byte{}
	}
}
