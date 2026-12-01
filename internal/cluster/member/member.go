// Package member runs one nucladbd process as a cluster node.
//
// Nodes agree on the cluster through Raft: which nodes exist, which node
// leads and which nodes copy each shard, the tenants, and the issued API
// keys. Each tenant is split into the same fixed number of shards by id;
// a node keeps its part of shard N of tenant T in a local tenant named
// router.ShardTenant(T, N), and replicas follow the shard's leader over
// WAL replication. The Raft leader moves shards when nodes join, leave
// or stay down, copying each one before it hands it over.
//
// Raft, replication and the routed calls between nodes run over mutual
// TLS when Config.TLS is set. Without it every one of them refuses
// non-loopback addresses, so the cluster stays on one host.
package member

import (
	"context"
	"crypto/tls"
	"encoding/json"
	"errors"
	"fmt"
	"log"
	"math"
	"net"
	"path/filepath"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	hraft "github.com/hashicorp/raft"
	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"

	"github.com/Rakshit-gen/nucladb/internal/auth"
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
	Repl string // WAL replication and requests to the Raft leader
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

// Write acknowledgement modes for Config.WriteAck.
const (
	// AckReplica confirms a write once a replica has it on disk too, so
	// losing any one node loses no confirmed write.
	AckReplica = "replica"
	// AckLeader confirms a write once the shard leader has it on disk.
	// Faster, but a leader that dies before its replicas catch up takes
	// its last writes with it.
	AckLeader = "leader"
)

// Config is one node's cluster settings.
type Config struct {
	// Self is this node. Its API address must be the one nucladbd serves.
	Self Peer
	// Peers starts a new cluster: every first node is given the same
	// list, Self included. Ignored once the node has Raft state.
	Peers []Peer
	// Join lists replication addresses of running members, for a node
	// that joins an existing cluster instead.
	Join []string

	Shards            int
	ReplicationFactor int
	// DataDir holds Raft's log and snapshots (in DataDir/.raft).
	DataDir string
	Store   *engine.Store
	// Default is the default tenant's index, created with the cluster.
	Default engine.IndexSpec
	// Keys, when set, keeps keys issued through the API in Raft, so every
	// node accepts them.
	Keys *auth.Keys

	// TLS makes Raft, replication and routed calls mutual TLS. Without
	// it every address must be loopback.
	TLS *tls.Config
	// DialOptions dial other nodes' gRPC API, for routed calls and health
	// probes. Empty means plain TCP.
	DialOptions []grpc.DialOption
	// WriteAck is AckReplica (the default) or AckLeader.
	WriteAck string
	// AckTimeout bounds how long a write waits for a replica. Zero is 5s.
	AckTimeout time.Duration
	// DownAfter is how long a node can stay unreachable before its
	// shards are copied to other nodes. Zero is 30s.
	DownAfter time.Duration

	// Timeouts tunes Raft. Zero uses one-second timers.
	Timeouts raft.Timeouts
	// HealthInterval is how often the Raft leader probes the other nodes;
	// three misses in a row fail a node's shards over. Zero is 1s.
	HealthInterval time.Duration
}

// Member is a running cluster node. It implements the API server's
// Cluster interface (see grpcapi.Server.ServeCluster).
type Member struct {
	*router.Service

	cfg       Config
	interval  time.Duration
	node      *raft.Node
	cluster   *cluster.Cluster
	checker   *health.Checker
	transport hraft.Transport
	closeT    func() error
	replLn    net.Listener
	client    replication.Client
	cancel    context.CancelFunc
	wg        sync.WaitGroup

	state atomic.Pointer[raft.State] // latest applied, for the write path

	acks *ackTracker
	// current maps a shard tenant this node follows to the leader address
	// it is streaming from, once the stream has passed its handshake.
	current sync.Map
	aligned sync.Map // shard tenant -> term of the last successful replication handshake
	// gates holds a *gate per shard tenant: local writes hold its write
	// side from BeforeWrite until applied; reads, and a handover fence
	// waiting them out, take its read side.
	gates    sync.Map
	confirms sync.Map // shard -> *confirmQueue
	leases   sync.Map // shard -> epochTime: until when reads need no leadership check
	ledSince sync.Map // shard -> epochTime: when this node first saw itself lead at that epoch
	// Set only by tests: holdTopology stops this node applying topology
	// changes, as a slow or partitioned node would; holdConverge stops the
	// Raft leader rearranging shards, so a test can move one by hand.
	holdTopology atomic.Bool
	holdConverge atomic.Bool
	commits      sync.Map // shard tenant -> *confirmQueue
	keysSeen     uint64
	keysSynced   bool
}

// Start runs the node. A node with Raft state picks up where it left
// off; otherwise it bootstraps with Config.Peers or joins through
// Config.Join.
func Start(cfg Config) (*Member, error) {
	if cfg.Self.ID == "" || cfg.Self.API == "" || cfg.Self.Raft == "" || cfg.Self.Repl == "" {
		return nil, errors.New("member: Self needs an id and raft, api and repl addresses")
	}
	if (len(cfg.Peers) == 0) == (len(cfg.Join) == 0) {
		return nil, errors.New("member: give either Peers (a new cluster) or Join (an existing one)")
	}
	if cfg.Shards < 1 || cfg.ReplicationFactor < 1 {
		return nil, errors.New("member: shards and replication factor must be at least 1")
	}
	if len(cfg.Peers) > 0 {
		found := false
		for _, p := range cfg.Peers {
			found = found || p == cfg.Self
		}
		if !found {
			return nil, fmt.Errorf("member: %s with these addresses is not in the peer list", cfg.Self.ID)
		}
	}
	if cfg.TLS == nil {
		addrs := []string{cfg.Self.Raft, cfg.Self.API, cfg.Self.Repl}
		for _, p := range cfg.Peers {
			addrs = append(addrs, p.Raft, p.API, p.Repl)
		}
		for _, a := range append(addrs, cfg.Join...) {
			if !loopback(a) {
				return nil, fmt.Errorf("member: %s isn't a loopback address; a cluster across machines needs TLS", a)
			}
		}
	}
	switch cfg.WriteAck {
	case "":
		cfg.WriteAck = AckReplica
	case AckReplica, AckLeader:
	default:
		return nil, fmt.Errorf("member: write ack must be %q or %q", AckReplica, AckLeader)
	}
	if cfg.AckTimeout <= 0 {
		cfg.AckTimeout = 5 * time.Second
	}
	if cfg.DownAfter <= 0 {
		cfg.DownAfter = 30 * time.Second
	}
	if err := cfg.Store.RequireSynchronousWAL(); err != nil {
		return nil, fmt.Errorf("member: enable synchronous WAL: %w", err)
	}
	m := &Member{cfg: cfg, interval: cfg.HealthInterval, acks: newAckTracker()}
	if m.interval <= 0 {
		m.interval = time.Second
	}
	m.client = replication.NewClient(cfg.TLS)

	ln, err := net.Listen("tcp", cfg.Self.Repl)
	if err != nil {
		return nil, err
	}
	m.replLn = ln
	if cfg.TLS != nil {
		tr, err := raft.NewTLSTransport(cfg.Self.Raft, cfg.TLS)
		if err != nil {
			_ = ln.Close()
			return nil, err
		}
		m.transport, m.closeT = tr, tr.Close
	} else {
		tr, err := raft.NewTCPTransport(cfg.Self.Raft)
		if err != nil {
			_ = ln.Close()
			return nil, err
		}
		m.transport, m.closeT = tr, tr.Close
	}
	deps, err := raft.DiskDeps(filepath.Join(cfg.DataDir, ".raft"), m.transport)
	if err != nil {
		m.closeListeners()
		return nil, err
	}
	deps.Timeouts = cfg.Timeouts
	if deps.Timeouts == (raft.Timeouts{}) {
		deps.Timeouts = raft.Timeouts{Heartbeat: time.Second, Election: time.Second, LeaderLease: 500 * time.Millisecond, Commit: 50 * time.Millisecond, Propose: 5 * time.Second}
	}
	if m.node, err = raft.New(cfg.Self.ID, deps); err != nil {
		m.closeListeners()
		return nil, err
	}
	if len(cfg.Peers) > 0 {
		servers := make([]hraft.Server, len(cfg.Peers))
		for i, p := range cfg.Peers {
			servers[i] = hraft.Server{ID: hraft.ServerID(p.ID), Address: hraft.ServerAddress(p.Raft)}
		}
		// Every first node bootstraps with the same list, which raft
		// treats as one cluster; a node with state already can't.
		if err := m.node.Bootstrap(servers); err != nil && !errors.Is(err, hraft.ErrCantBootstrap) {
			_ = m.node.Shutdown()
			m.closeListeners()
			return nil, err
		}
	}

	dial := cfg.DialOptions
	if len(dial) == 0 {
		dial = []grpc.DialOption{grpc.WithTransportCredentials(insecure.NewCredentials())}
	}
	m.cluster = cluster.New(m.node, cfg.Shards, 64, cfg.ReplicationFactor)
	m.cluster.SetReplicaPrefixes(m.shardPrefixes)
	m.Service = router.NewService(m.cluster, dial...)
	// Nodes are never evicted from Raft by the checker: a node that's
	// down has its shards copied elsewhere (see converge) but keeps its
	// vote, and takes its share back when it returns.
	m.checker = health.New(m.cluster, health.GRPCProber{DialOptions: dial}, cfg.Self.ID, m.interval, m.interval/2, 3, math.MaxInt)

	ctx, cancel := context.WithCancel(context.Background())
	m.cancel = cancel
	m.run(func() { m.cluster.Watch(ctx) })
	m.run(func() { m.checker.Run(ctx) })
	m.run(func() { m.leaderLoop(ctx) })
	m.run(func() { m.localLoop(ctx) })
	if len(cfg.Join) > 0 {
		m.run(func() { m.joinLoop(ctx) })
	}
	srv := &replication.Server{
		TLS:     cfg.TLS,
		Lookup:  m.lookup,
		OnAck:   m.acks.ack,
		Current: m.isCurrent,
		Handle:  m.handle,
	}
	m.run(func() {
		if err := srv.Serve(ctx, ln); err != nil {
			log.Printf("member: replication listener: %v", err)
		}
	})
	return m, nil
}

func (m *Member) run(fn func()) {
	m.wg.Add(1)
	go func() { defer m.wg.Done(); fn() }()
}

func (m *Member) closeListeners() {
	_ = m.replLn.Close()
	if m.closeT != nil {
		_ = m.closeT()
	}
}

// Close stops the node's loops and shuts Raft down. It doesn't leave the
// cluster (see Leave) or close the store.
func (m *Member) Close() error {
	m.cancel()
	_ = m.replLn.Close()
	m.wg.Wait()
	m.client.CloseIdle()
	err := m.node.Shutdown()
	_ = m.closeT()
	return errors.Join(err, m.Service.Close())
}

// State is the node's view of the cluster.
func (m *Member) State() raft.State { return m.node.State() }

// Ready reports whether the node knows a leader and has a complete,
// stable shard assignment from its local topology view.
func (m *Member) Ready() bool {
	st := m.state.Load()
	if st == nil || !m.node.Synced() || m.node.Leader() == "" || !allLed(*st, m.cfg.Shards) || len(st.Moving) != 0 {
		return false
	}
	for shard := range m.cfg.Shards {
		if st.ShardLeader[shard] == m.cfg.Self.ID || slices.Contains(st.ShardReplicas[shard], m.cfg.Self.ID) {
			if err := m.cfg.Store.CheckTenant(router.ShardTenant(engine.DefaultTenant, shard)); err != nil {
				return false
			}
		}
	}
	return true
}

// isCurrent reports whether this node's copy of a shard tenant is in
// step with the shard's leader: it is the leader, or it is streaming from
// the leader past the handshake.
func (m *Member) isCurrent(name string) bool {
	_, shard, ok := router.ParseShardTenant(name)
	st := m.state.Load()
	if !ok || st == nil {
		return false
	}
	leader := st.ShardLeader[shard]
	if leader == m.cfg.Self.ID {
		return true
	}
	addr, ok := m.current.Load(name)
	return ok && leader != "" && addr == st.Peers[leader].Repl
}

// lookup serves the local copies of shard tenants to followers and
// progress checks.
func (m *Member) lookup(name string) (*engine.Engine, error) {
	if !router.IsShardTenant(name) {
		return nil, engine.ErrTenantNotFound
	}
	return m.cfg.Store.Engine(name)
}

// shardPrefixes samples the durable sequence of each tenant independently.
type prefixRequest struct {
	Shard  int
	Leader string
	Term   uint64
	Tenant string // empty requests every tenant for promotion
}

const opReplicaPrefix = "replica-prefix"

func (m *Member) replicaPrefixes(payload []byte) ([]byte, error) {
	var req prefixRequest
	if err := json.Unmarshal(payload, &req); err != nil {
		return nil, err
	}
	st := m.state.Load()
	if st == nil || st.ShardLeader[req.Shard] != req.Leader || st.Terms[req.Shard] != req.Term ||
		req.Leader == m.cfg.Self.ID || !slices.Contains(st.ShardReplicas[req.Shard], m.cfg.Self.ID) {
		return nil, errors.New("replica assignment changed")
	}
	prefixes := make(map[string]uint64)
	addPrefix := func(tenant string) error {
		name := router.ShardTenant(tenant, req.Shard)
		term, ok := m.aligned.Load(name)
		if !ok || term != req.Term {
			return nil
		}
		e, err := m.lookup(name)
		if err != nil {
			return err
		}
		prefixes[tenant] = e.LastSeq()
		return nil
	}
	if req.Tenant != "" {
		if _, exists := st.Tenants[req.Tenant]; exists {
			if err := addPrefix(req.Tenant); err != nil {
				return nil, err
			}
		}
		return json.Marshal(prefixes)
	}
	for tenant := range st.Tenants {
		if err := addPrefix(tenant); err != nil {
			return nil, err
		}
	}
	return json.Marshal(prefixes)
}

func (m *Member) queryPrefixes(ctx context.Context, addr string, req prefixRequest) (map[string]uint64, error) {
	payload, err := json.Marshal(req)
	if err != nil {
		return nil, err
	}
	reply, err := m.client.Query(ctx, addr, opReplicaPrefix, payload)
	if err != nil {
		return nil, err
	}
	var prefixes map[string]uint64
	return prefixes, json.Unmarshal(reply, &prefixes)
}

func (m *Member) shardPrefixes(shard int, nodeID string) (map[string]uint64, bool) {
	st := m.node.State()
	addr := st.Peers[nodeID].Repl
	if addr == "" {
		return nil, false
	}
	ctx, cancel := context.WithTimeout(context.Background(), m.interval)
	defer cancel()
	prefixes, err := m.queryPrefixes(ctx, addr, prefixRequest{Shard: shard, Leader: st.ShardLeader[shard], Term: st.Terms[shard]})
	return prefixes, err == nil && len(prefixes) == len(st.Tenants)
}

// toLeader sends a request to the Raft leader, handling it here if this
// node is the leader.
func (m *Member) toLeader(ctx context.Context, op string, payload any) ([]byte, error) {
	return m.sendLeader(ctx, op, payload, m.client.Request)
}

// askLeader is toLeader for an op that is safe to run twice, so it can
// reuse connections (see replication.Client.Query).
func (m *Member) askLeader(ctx context.Context, op string, payload any) ([]byte, error) {
	return m.sendLeader(ctx, op, payload, m.client.Query)
}

func (m *Member) sendLeader(ctx context.Context, op string, payload any, send func(context.Context, string, string, []byte) ([]byte, error)) ([]byte, error) {
	b, err := json.Marshal(payload)
	if err != nil {
		return nil, err
	}
	if m.node.IsLeader() {
		return m.handleLeader(op, b)
	}
	leader := m.node.Leader()
	addr := m.node.Peer(leader).Repl
	if addr == "" {
		return nil, errNoLeader
	}
	return send(ctx, addr, op, b)
}

var errNoLeader = errors.New("member: no cluster leader right now; try again")

// handle answers requests from other nodes: the leader carries them out,
// any other node passes them on to the leader.
func (m *Member) handle(ctx context.Context, op string, payload []byte) ([]byte, error) {
	switch op {
	case opFence:
		return m.fenceLocal(ctx, payload)
	case opReplicaPrefix:
		return m.replicaPrefixes(payload)
	}
	if m.node.IsLeader() {
		return m.handleLeader(op, payload)
	}
	leader := m.node.Leader()
	addr := m.node.Peer(leader).Repl
	if addr == "" || leader == m.cfg.Self.ID {
		return nil, errNoLeader
	}
	return m.client.Request(ctx, addr, op, payload)
}

// joinLoop asks the cluster to add this node until it has.
func (m *Member) joinLoop(ctx context.Context) {
	self := m.cfg.Self
	for ctx.Err() == nil {
		if st := m.node.State(); st.Nodes[self.ID] == self.API && st.Peers[self.ID].Repl == self.Repl {
			return
		}
		for _, addr := range m.cfg.Join {
			rctx, cancel := context.WithTimeout(ctx, 10*time.Second)
			b, _ := json.Marshal(joinRequest{ID: self.ID, Raft: self.Raft, API: self.API, Repl: self.Repl})
			_, err := m.client.Request(rctx, addr, opJoin, b)
			cancel()
			if err == nil {
				break
			}
			log.Printf("member: joining through %s: %v", addr, err)
		}
		select {
		case <-ctx.Done():
		case <-time.After(m.interval):
		}
	}
}

// Leave asks the cluster to move every shard off nodeID and then remove
// it. It returns once the request is accepted; the move runs in the
// background, and the node can be stopped when State no longer lists it.
func (m *Member) Leave(ctx context.Context, nodeID string) error {
	_, err := m.toLeader(ctx, opLeave, nodeID)
	return err
}

// RequestLeave is Leave sent from outside the cluster, such as an
// operator's command, to any member's replication address.
func RequestLeave(ctx context.Context, client replication.Client, addr, nodeID string) error {
	b, _ := json.Marshal(nodeID)
	_, err := client.Request(ctx, addr, opLeave, b)
	return err
}

func loopback(addr string) bool {
	host, _, err := net.SplitHostPort(addr)
	if err != nil {
		return false
	}
	if host == "localhost" {
		return true
	}
	ip := net.ParseIP(host)
	return ip != nil && ip.IsLoopback()
}
