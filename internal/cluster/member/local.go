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

	"github.com/Rakshit-gen/nucladb/internal/auth"
	"github.com/Rakshit-gen/nucladb/internal/cluster/raft"
	"github.com/Rakshit-gen/nucladb/internal/cluster/router"
	"github.com/Rakshit-gen/nucladb/internal/engine"
	"github.com/Rakshit-gen/nucladb/internal/telemetry"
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
		term   uint64
		cancel context.CancelFunc
		done   <-chan struct{}
	}
	following := map[string]follower{}
	applied := map[string]raft.TenantSpec{}
	member := false
	defer func() {
		for _, f := range following {
			f.cancel()
		}
		for _, f := range following {
			<-f.done
		}
	}()
	topology := map[int]string{}
	changes := m.node.Subscribe()
	tick := time.NewTicker(m.interval)
	defer tick.Stop()
	for {
		if m.holdTopology.Load() {
			select {
			case <-ctx.Done():
				return
			case <-changes:
			case <-tick.C:
			}
			continue
		}
		// Synced before State: read the other way round, the state can be
		// from partway through a log replay that has finished by the time
		// Synced is asked.
		synced := m.node.Synced()
		st := m.node.State()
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
				term := st.Terms[shard]
				if f, ok := following[name]; ok && (f.addr != addr || f.term != term) {
					f.cancel()
					<-f.done
					delete(following, name)
				}
				if _, ok := following[name]; !ok && addr != "" {
					gate := m.gate(name)
					gate.read()
					gate.readDone()
					fctx, cancel := context.WithCancel(ctx)
					done := make(chan struct{})
					following[name] = follower{addr: addr, term: term, cancel: cancel, done: done}
					// Following can replace this copy from a snapshot,
					// restarting its sequence numbers below acks it got
					// as a leader. Not reset on becoming leader: the
					// replica's first ack can arrive before this loop
					// sees the change, and without new writes no other
					// ack would come.
					m.acks.reset(name)
					go func() {
						defer close(done)
						m.follow(fctx, name, addr, term)
					}()
				}
			}
		}
		for name, f := range following {
			if !wanted[name] {
				f.cancel()
				<-f.done
				delete(following, name)
			}
		}
		// Note when this node starts leading a shard at a new epoch, for
		// the handover wait in BeforeWrite.
		now := time.Now()
		for shard, leader := range st.ShardLeader {
			if leader != m.cfg.Self.ID {
				continue
			}
			if v, ok := m.ledSince.Load(shard); !ok || v.(epochTime).epoch != st.Epochs[shard] {
				m.ledSince.Store(shard, epochTime{st.Epochs[shard], now})
			}
		}
		// Publish new leadership after the old follower has stopped
		// applying records to the shared engine.
		m.state.Store(&st)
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
					m.aligned.Delete(id)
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
	err := m.cfg.Store.CreateTenantWithIndex(name, q, engine.IndexSpec{Dim: t.Dim, Metric: t.Metric, Index: t.Index, Fsync: "always"})
	if errors.Is(err, engine.ErrTenantExists) {
		return m.cfg.Store.SetQuota(name, q)
	}
	return err
}

// follow streams name from addr until ctx ends, reconnecting after
// errors.
func (m *Member) follow(ctx context.Context, name, addr string, term uint64) {
	e, err := m.cfg.Store.Engine(name)
	if err != nil {
		log.Printf("member: %s: %v", name, err)
		return
	}
	for ctx.Err() == nil {
		start := time.Now()
		err := m.client.FollowReady(ctx, addr, name, e, func() {
			if ctx.Err() != nil {
				return
			}
			m.aligned.Store(name, term)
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
func (m *Member) BeforeWrite(ctx context.Context, tenantID string) (func(), error) {
	_, shard, ok := router.ParseShardTenant(tenantID)
	if !ok {
		return func() {}, nil
	}
	if err := m.waitHandover(ctx, shard); err != nil {
		return nil, err
	}
	g := m.gate(tenantID)
	g.write()
	st := m.state.Load()
	if st == nil || st.ShardLeader[shard] != m.cfg.Self.ID {
		g.writeDone()
		// Unavailable, not FailedPrecondition: it clears once the caller
		// finds the new leader, and FailedPrecondition means it won't.
		return nil, status.Errorf(codes.Unavailable, "this node doesn't lead shard %d", shard)
	}
	if st.Moving[shard] != "" {
		g.writeDone()
		return nil, status.Errorf(codes.Unavailable, "shard %d is moving to %s", shard, st.Moving[shard])
	}
	// The leadership check comes after the write (see AfterWrite): a write
	// is acknowledged only once it is confirmed by a check or Raft commit
	// that started after it was applied.
	return g.writeDone, nil
}

// readLease is how long a successful leadership check lets this node
// serve reads of a shard without asking again. It is measured from when
// the check was sent, so the Raft leader's answer came later still.
const readLease = 200 * time.Millisecond

// handoverWait is how long a node that has just started leading a shard
// holds its writes, so the previous leader's read lease has run out
// before anything it couldn't see is written. Twice the lease leaves room
// for the two machines' clocks to run at somewhat different rates.
const handoverWait = 2 * readLease

type epochTime struct {
	epoch uint64
	at    time.Time
}

// waitHandover holds a write until handoverWait has passed since this node
// last started leading shard, at any epoch. BeforeWrite calls it so the
// wait happens before the write gate is taken; AfterWrite calls it again
// because only the epoch confirmed at acknowledgement counts.
func (m *Member) waitHandover(ctx context.Context, shard int) error {
	v, ok := m.ledSince.Load(shard)
	if !ok {
		return nil
	}
	wait := time.Until(v.(epochTime).at.Add(handoverWait))
	if wait <= 0 {
		return nil
	}
	t := time.NewTimer(wait)
	defer t.Stop()
	select {
	case <-t.C:
		return nil
	case <-ctx.Done():
		return status.Errorf(codes.Unavailable, "shard %d changed leader; try again", shard)
	}
}

func (m *Member) gate(name string) *gate {
	g, _ := m.gates.LoadOrStore(name, new(gate))
	return g.(*gate)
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
		g.read()
		g.readDone() // only waiting out the writes holding it
		e, err := m.cfg.Store.Engine(name)
		if err != nil {
			return nil, err
		}
		out[id] = e.LastSeq()
	}
	return json.Marshal(out)
}

// AfterWrite waits for a synchronous replica and a committed Raft
// watermark in AckReplica mode.
//
// The commit-shard proposal names this node and the shard's epoch, so a
// committed one also proves this node still led the shard after the write.
// When there is nothing new to commit (the write changed nothing, or an
// earlier round covered it), a leadership check stands in, so the answer
// never comes from a deposed leader.
func (m *Member) AfterWrite(ctx context.Context, tenantID string) error {
	if err := m.afterWrite(ctx, tenantID); err != nil {
		return err
	}
	// The handover wait has to hold at acknowledgement, not only at
	// admission: the commit round or leadership check above may have run
	// at a later epoch than BeforeWrite saw (leadership moved away and
	// back). That epoch's start was recorded before it was published, and
	// recorded starts only grow, so waiting on the latest one covers it.
	// Usually BeforeWrite already waited and this returns at once.
	if _, shard, ok := router.ParseShardTenant(tenantID); ok {
		return m.waitHandover(ctx, shard)
	}
	return nil
}

func (m *Member) afterWrite(ctx context.Context, tenantID string) error {
	if m.cfg.WriteAck == AckLeader || m.cfg.ReplicationFactor == 1 {
		return m.confirmShardLeader(ctx, tenantID)
	}
	committed, err := m.confirm(ctx, tenantID, "no replica confirmed the write on shard %d within %s")
	if err != nil || committed {
		return err
	}
	return m.confirmShardLeader(ctx, tenantID)
}

// confirmShardLeader checks with the Raft leader that this node still
// leads tenantID's shard. Concurrent callers share a check that started
// after they called (see confirmQueue).
func (m *Member) confirmShardLeader(ctx context.Context, tenantID string) error {
	_, shard, ok := router.ParseShardTenant(tenantID)
	if !ok {
		return nil
	}
	if err := servesShard(m.state.Load(), shard, m.cfg.Self.ID); err != nil {
		return err
	}
	ctx, cancel := context.WithTimeout(ctx, m.cfg.AckTimeout)
	defer cancel()
	q, _ := m.confirms.LoadOrStore(shard, new(confirmQueue))
	err := q.(*confirmQueue).do(ctx, func() error { return m.checkShardLeader(shard) })
	if ctx.Err() != nil && err == ctx.Err() {
		return status.Errorf(codes.Unavailable, "cannot establish leadership of shard %d: %v", shard, err)
	}
	return err
}

func servesShard(st *raft.State, shard int, self string) error {
	if st == nil || st.ShardLeader[shard] != self || st.Moving[shard] != "" {
		return status.Errorf(codes.Unavailable, "shard %d is unavailable on this node", shard)
	}
	return nil
}

// checkShardLeader is one leadership check for confirmShardLeader.
func (m *Member) checkShardLeader(shard int) error {
	st := m.state.Load()
	if err := servesShard(st, shard, m.cfg.Self.ID); err != nil {
		return err
	}
	ctx, cancel := context.WithTimeout(context.Background(), m.cfg.AckTimeout)
	defer cancel()
	start := time.Now()
	_, err := m.askLeader(ctx, "confirm-shard-leader", struct {
		Shard int
		Node  string
		Epoch uint64
	}{shard, m.cfg.Self.ID, st.Epochs[shard]})
	telemetry.ObserveSince(telemetry.LeaderFence, start)
	if err != nil {
		return status.Errorf(codes.Unavailable, "cannot establish leadership of shard %d: %v", shard, err)
	}
	m.leases.Store(shard, epochTime{st.Epochs[shard], start.Add(readLease)})
	return nil
}

// confirmReadLeader is confirmShardLeader for reads: within readLease of
// the last successful check at the same epoch, no new check is needed. A
// new leader of the shard holds writes for handoverWait, longer than any
// lease this node can still hold, so a read under the lease misses no
// acknowledged write.
func (m *Member) confirmReadLeader(ctx context.Context, tenantID string) error {
	_, shard, ok := router.ParseShardTenant(tenantID)
	if !ok {
		return nil
	}
	st := m.state.Load()
	if err := servesShard(st, shard, m.cfg.Self.ID); err != nil {
		return err
	}
	if v, ok := m.leases.Load(shard); ok {
		// The monotonic clock stops while the machine sleeps (Linux and
		// macOS both), so a lease could outlive a suspend. The wall clock
		// keeps going, so the lease has to hold on both.
		now := time.Now()
		if l := v.(epochTime); l.epoch == st.Epochs[shard] && now.Before(l.at) && now.Round(0).Before(l.at.Round(0)) {
			return nil
		}
	}
	return m.confirmShardLeader(ctx, tenantID)
}

// BeforeRead pins the local write gate until the caller has read the
// confirmed prefix. The topology check fences isolated former leaders.
func (m *Member) BeforeRead(ctx context.Context, tenantID string) (func(), error) {
	gate := m.gate(tenantID)
	gate.read()
	if err := m.confirmReadLeader(ctx, tenantID); err != nil {
		gate.readDone()
		return nil, err
	}
	if err := m.confirmed(ctx, tenantID, "shard %d's leader holds writes no replica confirmed within %s; try again"); err != nil {
		gate.readDone()
		return nil, err
	}
	return gate.readDone, nil
}

// confirmed waits until a replica has every write applied to tenantID,
// when writes need that. msg formats the error with the shard and the
// timeout.
func (m *Member) confirmed(ctx context.Context, tenantID, msg string) error {
	_, err := m.confirm(ctx, tenantID, msg)
	return err
}

// confirm is confirmed, also reporting whether it waited on a round that
// committed a prefix through Raft.
func (m *Member) confirm(ctx context.Context, tenantID, msg string) (committed bool, err error) {
	tenant, shard, ok := router.ParseShardTenant(tenantID)
	if !ok || m.cfg.WriteAck == AckLeader || m.cfg.ReplicationFactor == 1 {
		return false, nil
	}
	st := m.state.Load()
	if st == nil || len(st.ShardReplicas[shard]) == 0 {
		return false, status.Errorf(codes.Unavailable, "shard %d has no assigned replicas", shard)
	}
	e, err := m.cfg.Store.Engine(tenantID)
	if err != nil {
		return false, err
	}
	seq := e.LastSeq()
	if seq < st.Committed[shard][tenant] {
		return false, status.Errorf(codes.Unavailable, "shard %d is missing its committed prefix", shard)
	}
	if seq == st.Committed[shard][tenant] {
		return false, nil
	}
	ctx, cancel := context.WithTimeout(ctx, m.cfg.AckTimeout)
	defer cancel()
	// Writers and readers of a tenant share commit rounds. A round commits
	// the tenant's last sequence when it starts, which covers every write
	// applied before the caller joined it.
	q, _ := m.commits.LoadOrStore(tenantID, new(confirmQueue))
	err = q.(*confirmQueue).do(ctx, func() error { return m.commitPrefix(tenantID) })
	switch {
	case err == nil:
		return true, nil
	case errors.Is(err, errCovered):
		return false, nil
	case errors.Is(err, errUnconfirmed) || (ctx.Err() != nil && err == ctx.Err()):
		return false, status.Errorf(codes.Unavailable, msg, shard, m.cfg.AckTimeout)
	}
	return false, err
}

// errUnconfirmed is commitPrefix finding no replica that holds the prefix
// in time.
var errUnconfirmed = errors.New("member: no replica confirmed the prefix")

// errCovered is commitPrefix finding the prefix already committed, so it
// proposed nothing.
var errCovered = errors.New("member: prefix already committed")

// commitPrefix is one round of confirmed: it waits for a replica to hold
// tenantID's current last sequence and records that prefix through Raft.
func (m *Member) commitPrefix(tenantID string) error {
	tenant, shard, _ := router.ParseShardTenant(tenantID)
	st := m.state.Load()
	if st == nil || len(st.ShardReplicas[shard]) == 0 {
		return status.Errorf(codes.Unavailable, "shard %d has no assigned replicas", shard)
	}
	e, err := m.cfg.Store.Engine(tenantID)
	if err != nil {
		return err
	}
	seq := e.LastSeq()
	if seq < st.Committed[shard][tenant] {
		return status.Errorf(codes.Unavailable, "shard %d is missing its committed prefix", shard)
	}
	if seq == st.Committed[shard][tenant] {
		return errCovered
	}
	ctx, cancel := context.WithTimeout(context.Background(), m.cfg.AckTimeout)
	defer cancel()
	start := time.Now()
	acked := m.acks.wait(ctx, tenantID, seq)
	telemetry.ObserveSince(telemetry.ReplicaWait, start)
	if !acked {
		return errUnconfirmed
	}
	for _, replica := range st.ShardReplicas[shard] {
		if replica == m.cfg.Self.ID || st.Peers[replica].Repl == "" {
			continue
		}
		probe, stop := context.WithTimeout(ctx, m.interval)
		start = time.Now()
		prefixes, err := m.queryPrefixes(probe, st.Peers[replica].Repl, prefixRequest{
			Shard: shard, Leader: m.cfg.Self.ID, Term: st.Terms[shard], Tenant: tenant,
		})
		telemetry.ObserveSince(telemetry.FollowerProof, start)
		stop()
		if err != nil || prefixes[tenant] < seq {
			continue
		}
		start = time.Now()
		// commit-shard only raises the prefix and checks the epoch, so
		// sending it twice is safe and it may reuse a connection.
		_, err = m.askLeader(ctx, "commit-shard", shardCommit{
			Shard: shard, Leader: m.cfg.Self.ID, Replica: replica, Tenant: tenant, Epoch: st.Epochs[shard], Seq: seq,
		})
		telemetry.ObserveSince(telemetry.RaftCommit, start)
		if err == nil {
			return nil
		}
		return status.Errorf(codes.Unavailable, "shard %d commit failed: %v", shard, err)
	}
	return errUnconfirmed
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

// keyStore sends issued-key mutations to the Raft leader.
type keyStore struct{ m *Member }

func (k keyStore) MutateKeys(change auth.KeyMutation) (auth.KeySnapshot, error) {
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	reply, err := k.m.toLeader(ctx, opMutateKeys, change)
	if err != nil {
		return auth.KeySnapshot{}, err
	}
	if len(reply) == 0 {
		return auth.KeySnapshot{}, auth.ErrUnknownKeyID
	}
	var snapshot auth.KeySnapshot
	err = json.Unmarshal(reply, &snapshot)
	return snapshot, err
}

// syncKeys reloads issued keys when another node changed them.
func (m *Member) syncKeys(st raft.State) {
	if m.cfg.Keys == nil || (m.keysSynced && st.KeysRevision == m.keysSeen) {
		return
	}
	snapshot := auth.KeySnapshot{Data: st.Keys, Revision: st.KeysRevision}
	if err := m.cfg.Keys.SyncReplicatedKeys(keyStore{m}, snapshot); err != nil {
		log.Printf("member: loading issued API keys: %v", err)
		return
	}
	m.keysSeen = st.KeysRevision
	m.keysSynced = true
}
