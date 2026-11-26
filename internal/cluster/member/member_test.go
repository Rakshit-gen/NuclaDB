package member

import (
	"context"
	"net"
	"strconv"
	"testing"
	"time"

	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/health"
	healthpb "google.golang.org/grpc/health/grpc_health_v1"

	grpcapi "github.com/Rakshit-gen/nucladb/internal/api/grpc"
	"github.com/Rakshit-gen/nucladb/internal/cluster/raft"
	"github.com/Rakshit-gen/nucladb/internal/cluster/router"
	"github.com/Rakshit-gen/nucladb/internal/engine"
	"github.com/Rakshit-gen/nucladb/internal/index/hnsw"
	pb "github.com/Rakshit-gen/nucladb/proto/nucladbv1"
)

func freeAddr(t *testing.T) string {
	t.Helper()
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	defer ln.Close()
	return ln.Addr().String()
}

type testNode struct {
	m    *Member
	srv  *grpc.Server
	stop func()
}

func startNode(t *testing.T, id string, peers []Peer, dir string) *testNode {
	t.Helper()
	store, err := engine.OpenStore(dir, hnsw.Config{Dim: 2, Metric: hnsw.L2(), Seed: 1})
	if err != nil {
		t.Fatal(err)
	}
	m, err := Start(Config{
		NodeID: id, Peers: peers, Shards: 4, ReplicationFactor: 2, DataDir: dir, Store: store,
		Timeouts:       raft.Timeouts{Heartbeat: 100 * time.Millisecond, Election: 100 * time.Millisecond, LeaderLease: 50 * time.Millisecond, Commit: 10 * time.Millisecond},
		HealthInterval: 100 * time.Millisecond,
		DialOptions:    []grpc.DialOption{grpc.WithTransportCredentials(insecure.NewCredentials())},
	})
	if err != nil {
		t.Fatal(err)
	}
	var api string
	for _, p := range peers {
		if p.ID == id {
			api = p.API
		}
	}
	ln, err := net.Listen("tcp", api)
	if err != nil {
		t.Fatal(err)
	}
	svc := grpcapi.New(store)
	svc.RouteDefaultTenant(m.Service, router.IsShardTenant)
	srv := grpc.NewServer()
	pb.RegisterNuclaDBServer(srv, svc)
	hs := health.NewServer()
	healthpb.RegisterHealthServer(srv, hs)
	go func() { _ = srv.Serve(ln) }()
	n := &testNode{m: m, srv: srv}
	stopped := false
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
	return n
}

func eventually(t *testing.T, what string, fn func() error) {
	t.Helper()
	deadline := time.Now().Add(15 * time.Second)
	for {
		err := fn()
		if err == nil {
			return
		}
		if time.Now().After(deadline) {
			t.Fatalf("%s: %v", what, err)
		}
		time.Sleep(100 * time.Millisecond)
	}
}

// Three nodes form a cluster, serve the default tenant across shards from
// any node, and keep every vector readable after one node dies.
func TestThreeNodesSurviveOneLoss(t *testing.T) {
	var peers []Peer
	for i := 0; i < 3; i++ {
		peers = append(peers, Peer{ID: "n" + strconv.Itoa(i), Raft: freeAddr(t), API: freeAddr(t), Repl: freeAddr(t)})
	}
	nodes := make([]*testNode, 3)
	for i, p := range peers {
		nodes[i] = startNode(t, p.ID, peers, t.TempDir())
	}

	client := func(i int) pb.NuclaDBClient {
		conn, err := grpc.NewClient(peers[i].API, grpc.WithTransportCredentials(insecure.NewCredentials()))
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() { conn.Close() })
		return pb.NewNuclaDBClient(conn)
	}
	ctx := context.Background()
	c0 := client(0)
	eventually(t, "shards assigned", func() error {
		st := nodes[0].m.node.State()
		for shard := 0; shard < 4; shard++ {
			if st.ShardLeader[shard] == "" || len(st.ShardReplicas[shard]) != 1 {
				return context.DeadlineExceeded
			}
		}
		return nil
	})

	var vecs []*pb.Vector
	for i := 0; i < 40; i++ {
		vecs = append(vecs, &pb.Vector{Id: strconv.Itoa(i), Values: []float32{float32(i), 1}})
	}
	eventually(t, "batch upsert once shards are assigned", func() error {
		_, err := c0.BatchUpsert(ctx, &pb.BatchUpsertRequest{Vectors: vecs})
		return err
	})

	// Kill the leader of shard 0 (not node 0, which the test talks to,
	// unless it is the only choice).
	st := nodes[0].m.node.State()
	victim := -1
	for i, p := range peers {
		if p.ID == st.ShardLeader[0] {
			victim = i
		}
	}
	if victim == 0 {
		c0 = client(1)
	}
	// Give replicas time to catch up before the kill.
	eventually(t, "replicas caught up", func() error {
		for shard := 0; shard < 4; shard++ {
			want := -1
			for _, id := range append([]string{st.ShardLeader[shard]}, st.ShardReplicas[shard]...) {
				for i, p := range peers {
					if p.ID != id {
						continue
					}
					e, err := nodes[i].m.cfg.Store.Engine(router.ShardTenant(shard))
					if err != nil {
						return err
					}
					if want == -1 {
						want = e.Len()
					} else if e.Len() != want {
						return context.DeadlineExceeded
					}
				}
			}
		}
		return nil
	})
	nodes[victim].stop()

	eventually(t, "every vector readable after the kill", func() error {
		resp, err := c0.Count(ctx, &pb.CountRequest{})
		if err != nil {
			return err
		}
		if resp.GetCount() != 40 {
			return context.DeadlineExceeded
		}
		res, err := c0.Search(ctx, &pb.SearchRequest{Query: []float32{39, 1}, TopK: 1})
		if err != nil {
			return err
		}
		if len(res.GetMatches()) != 1 || res.GetMatches()[0].GetId() != "39" {
			return context.DeadlineExceeded
		}
		return nil
	})
	if _, err := c0.Insert(ctx, &pb.InsertRequest{Vector: &pb.Vector{Id: "100", Values: []float32{100, 1}}}); err != nil {
		t.Fatalf("write after failover: %v", err)
	}
	if got, err := c0.Get(ctx, &pb.GetRequest{Id: "100"}); err != nil || got.GetVector().GetId() != "100" {
		t.Fatalf("read back after failover: %v, %v", got, err)
	}
}

func TestParsePeers(t *testing.T) {
	peers, err := ParsePeers("a=127.0.0.1:1,127.0.0.1:2,127.0.0.1:3; b=127.0.0.1:4,127.0.0.1:5,127.0.0.1:6;")
	if err != nil || len(peers) != 2 || peers[1] != (Peer{"b", "127.0.0.1:4", "127.0.0.1:5", "127.0.0.1:6"}) {
		t.Fatalf("%+v, %v", peers, err)
	}
	for _, bad := range []string{"", "a=1,2", "a=127.0.0.1:1,127.0.0.1:2,nope", "a=127.0.0.1:1,127.0.0.1:2,127.0.0.1:3;a=127.0.0.1:4,127.0.0.1:5,127.0.0.1:6"} {
		if _, err := ParsePeers(bad); err == nil {
			t.Errorf("ParsePeers(%q) accepted", bad)
		}
	}
}
