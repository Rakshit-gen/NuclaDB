package jepsen

import (
	"context"
	"fmt"
	"net"
	"strconv"
	"testing"
	"time"

	"github.com/anishathalye/porcupine"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/health"
	healthpb "google.golang.org/grpc/health/grpc_health_v1"
	"google.golang.org/grpc/status"

	grpcapi "github.com/Rakshit-gen/nucladb/internal/api/grpc"
	"github.com/Rakshit-gen/nucladb/internal/auth"
	cm "github.com/Rakshit-gen/nucladb/internal/cluster/member"
	crraft "github.com/Rakshit-gen/nucladb/internal/cluster/raft"
	"github.com/Rakshit-gen/nucladb/internal/engine"
	"github.com/Rakshit-gen/nucladb/internal/index/hnsw"
	pb "github.com/Rakshit-gen/nucladb/proto/nucladbv1"
)

const replicaTestKey = "admin-key-for-jepsen-tests-0123"

// nodeStore drives one node's public API, the way a client does.
type nodeStore struct{ c pb.NuclaDBClient }

func (s nodeStore) put(ctx context.Context, key int) error {
	_, err := s.c.Insert(ctx, &pb.InsertRequest{Vector: &pb.Vector{Id: strconv.Itoa(key), Values: vectorFor(key)}})
	return err
}

func (s nodeStore) del(ctx context.Context, key int) error {
	_, err := s.c.Delete(ctx, &pb.DeleteRequest{Id: strconv.Itoa(key)})
	return err
}

func (s nodeStore) get(ctx context.Context, key int) (bool, error) {
	_, err := s.c.Get(ctx, &pb.GetRequest{Id: strconv.Itoa(key)})
	if status.Code(err) == codes.NotFound {
		return false, nil
	}
	return err == nil, err
}

type replicaNode struct {
	m    *cm.Member
	api  pb.NuclaDBClient
	stop func()
}

func startReplicaNode(t *testing.T, self cm.Peer, peers []cm.Peer, api, raftPort, replPort net.Listener) *replicaNode {
	t.Helper()
	dir := t.TempDir()
	store, err := engine.OpenStore(dir, hnsw.Config{Dim: numKeys, Metric: hnsw.L2(), Seed: 1})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = store.Close() })
	keys, err := auth.New([]auth.Key{{Key: replicaTestKey, Tenants: []string{"*"}, Admin: true}})
	if err != nil {
		t.Fatal(err)
	}
	// The member binds its own internal listeners. Release their reservations
	// immediately before starting it, while the API listener stays bound.
	for _, listener := range []net.Listener{raftPort, replPort} {
		if err := listener.Close(); err != nil {
			t.Fatal(err)
		}
	}
	m, err := cm.Start(cm.Config{
		Self: self, Peers: peers,
		Shards: 4, ReplicationFactor: 2, DataDir: dir, Store: store,
		Default:    engine.IndexSpec{Dim: numKeys, Metric: "l2", Index: "hnsw"},
		Keys:       keys,
		WriteAck:   cm.AckReplica, // the default, spelled out
		DownAfter:  time.Second,
		AckTimeout: 2 * time.Second,
		// See newCluster for why these are slower than the package defaults.
		Timeouts:       crraft.Timeouts{Heartbeat: 400 * time.Millisecond, Election: 400 * time.Millisecond, LeaderLease: 200 * time.Millisecond, Commit: 10 * time.Millisecond},
		HealthInterval: 100 * time.Millisecond,
	})
	if err != nil {
		t.Fatal(err)
	}
	svc := grpcapi.New(store)
	svc.RequireKeys(keys)
	svc.ServeCluster(m)
	srv := grpc.NewServer(grpc.UnaryInterceptor(auth.UnaryServerInterceptor()))
	pb.RegisterNuclaDBServer(srv, svc)
	healthpb.RegisterHealthServer(srv, health.NewServer())
	go func() { _ = srv.Serve(api) }()

	stopped := false
	n := &replicaNode{m: m}
	n.stop = func() {
		if stopped {
			return
		}
		stopped = true
		srv.Stop()
		_ = m.Close()
		_ = store.Close()
	}
	t.Cleanup(n.stop)
	conn, err := grpc.NewClient(self.API,
		grpc.WithPerRPCCredentials(auth.Bearer(replicaTestKey)),
		grpc.WithTransportCredentials(insecure.NewCredentials()))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = conn.Close() })
	n.api = pb.NewNuclaDBClient(conn)
	return n
}

// TestReplicaAckFailoverLinearizability is TestFailoverLinearizability
// for the default write mode, through the real member layer: a write is
// confirmed only once a replica has it on disk. Three nodes; the one
// leading the most shards is killed mid-workload, the health checker
// fails its shards over, and clients on the other two nodes keep going.
// Unlike leader mode, this mode promises no confirmed write is lost, so
// the history must be linearizable.
func TestReplicaAckFailoverLinearizability(t *testing.T) {
	listen := func() net.Listener {
		t.Helper()
		ln, err := net.Listen("tcp", "127.0.0.1:0")
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() { _ = ln.Close() })
		return ln
	}
	peers := make([]cm.Peer, 3)
	type listeners struct{ api, raft, repl net.Listener }
	ports := make([]listeners, len(peers))
	for i := range peers {
		api, raftPort, replPort := listen(), listen(), listen()
		ports[i] = listeners{api, raftPort, replPort}
		peers[i] = cm.Peer{ID: fmt.Sprintf("n%d", i), Raft: raftPort.Addr().String(), API: api.Addr().String(), Repl: replPort.Addr().String()}
	}
	nodes := map[string]*replicaNode{}
	for i, p := range peers {
		l := ports[i]
		nodes[p.ID] = startReplicaNode(t, p, peers, l.api, l.raft, l.repl)
	}
	ready := func() error {
		st := nodes["n0"].m.State()
		for s := range 4 {
			if st.ShardLeader[s] == "" || len(st.ShardReplicas[s]) == 0 {
				return fmt.Errorf("shard %d not assigned", s)
			}
		}
		_, err := nodes["n0"].api.Count(context.Background(), &pb.CountRequest{})
		return err
	}
	for deadline := time.Now().Add(30 * time.Second); ready() != nil; time.Sleep(100 * time.Millisecond) {
		if time.Now().After(deadline) {
			t.Fatalf("cluster never became ready: %v", ready())
		}
	}

	lead := map[string]int{}
	for _, id := range nodes["n0"].m.State().ShardLeader {
		lead[id]++
	}
	victim := "n0"
	for id, n := range lead {
		if n > lead[victim] {
			victim = id
		}
	}
	var survivors []store
	for _, p := range peers {
		if p.ID != victim {
			survivors = append(survivors, nodeStore{nodes[p.ID].api})
		}
	}

	history := runOn(func(c int) store { return survivors[c%len(survivors)] }, 6, 5*time.Second, nodes[victim].stop)
	survivor := nodes[peers[0].ID]
	if victim == peers[0].ID {
		survivor = nodes[peers[1].ID]
	}
	for shard, leader := range survivor.m.State().ShardLeader {
		if leader == victim {
			t.Fatalf("shard %d still led by the killed node %s: failover never happened, so this checked nothing", shard, victim)
		}
	}
	if len(history) < 50 {
		t.Fatalf("only recorded %d ops, too few to mean anything", len(history))
	}
	res, info := porcupine.CheckOperationsVerbose(jepsenModel, history, 30*time.Second)
	if res == porcupine.Unknown {
		t.Fatalf("checker timed out on %d ops", len(history))
	}
	if res == porcupine.Illegal {
		path := t.TempDir() + "/history.html"
		if err := porcupine.VisualizePath(jepsenModel, info, path); err == nil {
			t.Logf("history visualization: %s", path)
		}
		t.Fatalf("not linearizable across failover in replica-ack mode (%d ops, killed %s)", len(history), victim)
	}
	t.Logf("%d ops, killed %s (led %d of 4 shards): linearizable", len(history), victim, lead[victim])
}
