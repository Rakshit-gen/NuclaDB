// Package member runs one nucladbd process as a member of a static
// cluster: every node is started with the same peer list, they form a
// Raft group over it, the Raft leader assigns shards, and each node keeps
// its replica copies following the shard leaders over WAL replication.
//
// Raft and replication have no authentication or encryption yet, so both
// refuse non-loopback addresses: a cluster is several processes on one
// host until those transports are secured.
package member

import (
	"context"
	"errors"
	"fmt"
	"log"
	"math"
	"net"
	"path/filepath"
	"strings"
	"sync"
	"time"

	hraft "github.com/hashicorp/raft"
	"google.golang.org/grpc"

	"github.com/Rakshit-gen/nucladb/internal/cluster"
	"github.com/Rakshit-gen/nucladb/internal/cluster/health"
	"github.com/Rakshit-gen/nucladb/internal/cluster/raft"
	"github.com/Rakshit-gen/nucladb/internal/cluster/replication"
	"github.com/Rakshit-gen/nucladb/internal/cluster/router"
	"github.com/Rakshit-gen/nucladb/internal/engine"
)

// Peer is one cluster node's addresses.
type Peer struct {
	ID   string
	Raft string // Raft transport
	API  string // gRPC API, where routed calls and health probes go
	Repl string // WAL replication listener
}

// ParsePeers reads "id=raft,api,repl;id=raft,api,repl;...".
func ParsePeers(s string) ([]Peer, error) {
	var peers []Peer
	seen := map[string]bool{}
	for _, part := range strings.Split(s, ";") {
		part = strings.TrimSpace(part)
		if part == "" {
			continue
		}
		id, addrs, ok := strings.Cut(part, "=")
		a := strings.Split(addrs, ",")
		if !ok || id == "" || len(a) != 3 {
			return nil, fmt.Errorf("member: peer %q is not id=raft,api,repl", part)
		}
		for _, addr := range a {
			if _, _, err := net.SplitHostPort(addr); err != nil {
				return nil, fmt.Errorf("member: peer %s: %w", id, err)
			}
		}
		if seen[id] {
			return nil, fmt.Errorf("member: peer %s listed twice", id)
		}
		seen[id] = true
		peers = append(peers, Peer{ID: id, Raft: a[0], API: a[1], Repl: a[2]})
	}
	if len(peers) == 0 {
		return nil, errors.New("member: no peers")
	}
	return peers, nil
}

// Config is one node's cluster settings.
type Config struct {
	NodeID            string
	Peers             []Peer // the same list, in any order, on every node
	Shards            int
	ReplicationFactor int
	// DataDir holds Raft's log and snapshots (in DataDir/.raft).
	DataDir string
	Store   *engine.Store
	// Timeouts tunes Raft. Zero uses one-second timers.
	Timeouts raft.Timeouts
	// HealthInterval is how often the Raft leader probes the other nodes;
	// three misses in a row fail a node's shards over. Zero means 1s.
	HealthInterval time.Duration
	// DialOptions dial other nodes' API (routed calls and health probes).
	DialOptions []grpc.DialOption
}

// Member is a running cluster node.
type Member struct {
	// Service routes default-tenant calls to the shard leaders; hand it
	// to grpcapi.Server.RouteDefaultTenant.
	Service *router.Service

	cfg       Config
	self      Peer
	repl      map[string]string // node id -> replication address
	node      *raft.Node
	cluster   *cluster.Cluster
	transport *hraft.NetworkTransport
	replLn    net.Listener
	cancel    context.CancelFunc
	wg        sync.WaitGroup
}

// Start joins the cluster. Every node bootstraps Raft with the full peer
// list, which hashicorp/raft treats as one cluster as long as the lists
// match; on restart the existing Raft state is used instead.
func Start(cfg Config) (*Member, error) {
	m := &Member{cfg: cfg, repl: map[string]string{}}
	servers := make([]hraft.Server, len(cfg.Peers))
	for i, p := range cfg.Peers {
		if p.ID == cfg.NodeID {
			m.self = p
		}
		m.repl[p.ID] = p.Repl
		servers[i] = hraft.Server{ID: hraft.ServerID(p.ID), Address: hraft.ServerAddress(p.Raft)}
	}
	if m.self.ID == "" {
		return nil, fmt.Errorf("member: node %q is not in the peer list", cfg.NodeID)
	}
	if cfg.Shards < 1 || cfg.ReplicationFactor < 1 || cfg.ReplicationFactor > len(cfg.Peers) {
		return nil, fmt.Errorf("member: need shards >= 1 and 1 <= replication factor <= %d peers", len(cfg.Peers))
	}
	for shard := range cfg.Shards {
		err := cfg.Store.CreateTenant(router.ShardTenant(shard), engine.Quota{})
		if err != nil && !errors.Is(err, engine.ErrTenantExists) {
			return nil, err
		}
	}

	ln, err := net.Listen("tcp", m.self.Repl)
	if err != nil {
		return nil, err
	}
	m.replLn = ln
	if m.transport, err = raft.NewTCPTransport(m.self.Raft); err != nil {
		_ = ln.Close()
		return nil, err
	}
	deps, err := raft.DiskDeps(filepath.Join(cfg.DataDir, ".raft"), m.transport)
	if err != nil {
		m.closeListeners()
		return nil, err
	}
	t := cfg.Timeouts
	if t == (raft.Timeouts{}) {
		t = raft.Timeouts{Heartbeat: time.Second, Election: time.Second, LeaderLease: 500 * time.Millisecond, Commit: 50 * time.Millisecond, Propose: 5 * time.Second}
	}
	deps.Timeouts = t
	if m.node, err = raft.New(cfg.NodeID, deps); err != nil {
		m.closeListeners()
		return nil, err
	}
	if err := m.node.Bootstrap(servers); err != nil && !errors.Is(err, hraft.ErrCantBootstrap) {
		_ = m.node.Shutdown()
		m.closeListeners()
		return nil, err
	}
	m.cluster = cluster.New(m.node, cfg.Shards, 64, cfg.ReplicationFactor)
	m.Service = router.NewService(m.cluster, cfg.DialOptions...)

	ctx, cancel := context.WithCancel(context.Background())
	m.cancel = cancel
	interval := cfg.HealthInterval
	if interval <= 0 {
		interval = time.Second
	}
	// Nodes are never evicted: membership is the static peer list, and a
	// node that comes back takes up its replica copies again.
	checker := health.New(m.cluster, health.GRPCProber{DialOptions: cfg.DialOptions}, cfg.NodeID, interval, interval/2, 3, math.MaxInt)
	m.run(func() { m.cluster.Watch(ctx) })
	m.run(func() { checker.Run(ctx) })
	m.run(func() { m.seed(ctx, interval) })
	m.run(func() { m.reconcile(ctx, interval) })
	m.run(func() {
		err := replication.ServeNamed(ctx, ln, func(name string) (*engine.Engine, error) {
			if !router.IsShardTenant(name) {
				return nil, engine.ErrTenantNotFound
			}
			return cfg.Store.Engine(name)
		})
		if err != nil {
			log.Printf("member: replication listener: %v", err)
		}
	})
	return m, nil
}

func (m *Member) run(fn func()) {
	m.wg.Add(1)
	go func() { defer m.wg.Done(); fn() }()
}

// Cluster is the node's view of the shard assignment.
func (m *Member) Cluster() *cluster.Cluster { return m.cluster }

func (m *Member) closeListeners() {
	_ = m.replLn.Close()
	if m.transport != nil {
		_ = m.transport.Close()
	}
}

// Close leaves the loops and shuts Raft down. It doesn't close the store.
func (m *Member) Close() error {
	m.cancel()
	_ = m.replLn.Close()
	m.wg.Wait()
	err := m.node.Shutdown()
	_ = m.transport.Close()
	return errors.Join(err, m.Service.Close())
}

// seed runs on the Raft leader: it records every peer's API address and
// assigns shards that have no leader yet. It never rebalances shards that
// already have one, since after a failover that would hand a shard back
// to a node whose copy may be behind.
func (m *Member) seed(ctx context.Context, every time.Duration) {
	tick := time.NewTicker(every)
	defer tick.Stop()
	for {
		if m.node.IsLeader() {
			if err := m.seedOnce(); err != nil {
				log.Printf("member: assigning shards: %v", err)
			}
		}
		select {
		case <-ctx.Done():
			return
		case <-tick.C:
		}
	}
}

func (m *Member) seedOnce() error {
	st := m.node.State()
	for _, p := range m.cfg.Peers {
		if st.Nodes[p.ID] != p.API {
			if err := m.node.AddNode(p.ID, p.API); err != nil {
				return err
			}
		}
	}
	st = m.node.State()
	for shard := range m.cfg.Shards {
		if st.ShardLeader[shard] == "" {
			m.cluster.Refresh()
			return m.cluster.Rebalance()
		}
	}
	return nil
}

// reconcile keeps one follower running for each shard this node holds a
// replica of, pointed at the shard's current leader.
func (m *Member) reconcile(ctx context.Context, every time.Duration) {
	type follower struct {
		leader string
		cancel context.CancelFunc
	}
	following := map[int]follower{}
	defer func() {
		for _, f := range following {
			f.cancel()
		}
	}()
	changes := m.node.Subscribe()
	tick := time.NewTicker(every)
	defer tick.Stop()
	for {
		st := m.node.State()
		for shard := range m.cfg.Shards {
			leader := st.ShardLeader[shard]
			want := ""
			if leader != "" && leader != m.cfg.NodeID && contains(st.ShardReplicas[shard], m.cfg.NodeID) {
				want = leader
			}
			f, ok := following[shard]
			if ok && f.leader == want {
				continue
			}
			if ok {
				f.cancel()
				delete(following, shard)
			}
			if want == "" {
				continue
			}
			fctx, cancel := context.WithCancel(ctx)
			following[shard] = follower{leader: want, cancel: cancel}
			go m.follow(fctx, shard, m.repl[want], every)
		}
		select {
		case <-ctx.Done():
			return
		case <-changes:
		case <-tick.C:
		}
	}
}

// follow streams shard from addr until ctx ends, reconnecting after
// errors.
func (m *Member) follow(ctx context.Context, shard int, addr string, backoff time.Duration) {
	name := router.ShardTenant(shard)
	e, err := m.cfg.Store.Engine(name)
	if err != nil {
		log.Printf("member: %s: %v", name, err)
		return
	}
	for ctx.Err() == nil {
		if err := replication.FollowNamed(ctx, addr, name, e); err != nil && ctx.Err() == nil {
			log.Printf("member: following %s at %s: %v", name, addr, err)
		}
		select {
		case <-ctx.Done():
		case <-time.After(backoff):
		}
	}
}

func contains(ids []string, id string) bool {
	for _, x := range ids {
		if x == id {
			return true
		}
	}
	return false
}
