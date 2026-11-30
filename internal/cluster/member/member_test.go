package member

import (
	"context"
	"crypto/tls"
	"fmt"
	"math/rand/v2"
	"net"
	"slices"
	"strconv"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/health"
	healthpb "google.golang.org/grpc/health/grpc_health_v1"
	"google.golang.org/grpc/status"

	grpcapi "github.com/Rakshit-gen/nucladb/internal/api/grpc"
	"github.com/Rakshit-gen/nucladb/internal/auth"
	"github.com/Rakshit-gen/nucladb/internal/cluster/clustertls"
	"github.com/Rakshit-gen/nucladb/internal/cluster/raft"
	"github.com/Rakshit-gen/nucladb/internal/cluster/router"
	"github.com/Rakshit-gen/nucladb/internal/engine"
	"github.com/Rakshit-gen/nucladb/internal/index/hnsw"
	pb "github.com/Rakshit-gen/nucladb/proto/nucladbv1"
)

// nextPort hands out test ports from 20000 to 32767, below the
// ephemeral ranges of Linux (32768 up) and macOS (49152 up). A port taken
// from :0 and closed until a node binds it again can meanwhile become
// the local end of an outgoing connection; these can't. The random start
// keeps test binaries running at once apart.
var nextPort = atomic.Int32{}

func init() { nextPort.Store(20000 + rand.Int32N(10000)) }

func freeAddr(t *testing.T) string {
	t.Helper()
	for range 1000 {
		port := nextPort.Add(1)
		if port > 32767 {
			nextPort.CompareAndSwap(port, 20000)
			continue
		}
		addr := fmt.Sprintf("127.0.0.1:%d", port)
		if ln, err := net.Listen("tcp", addr); err == nil {
			ln.Close()
			return addr
		}
	}
	t.Fatal("no free port")
	return ""
}

func newPeer(t *testing.T, id string) Peer {
	return Peer{ID: id, Raft: freeAddr(t), API: freeAddr(t), Repl: freeAddr(t)}
}

type testNode struct {
	m    *Member
	keys *auth.Keys
	stop func()
}

// testDownAfter is how long a node is unreachable before its shards are
// moved off it. Short, so tests see rebalancing; a test may raise it.
var testDownAfter = time.Second

// testAckTimeout is how long a test node's writes wait for a replica.
var testAckTimeout = 2 * time.Second

const adminKey = "admin-key-for-member-tests-0123"

func startNode(t *testing.T, self Peer, peers []Peer, join []string, tlsCfg *tls.Config) *testNode {
	t.Helper()
	return startNodeIn(t, t.TempDir(), self, peers, join, tlsCfg)
}

// startNodeIn starts a node on dir, so a test can restart it on its data.
func startNodeIn(t *testing.T, dir string, self Peer, peers []Peer, join []string, tlsCfg *tls.Config) *testNode {
	t.Helper()
	store, err := engine.OpenStore(dir, hnsw.Config{Dim: 2, Metric: hnsw.L2(), Seed: 1})
	if err != nil {
		t.Fatal(err)
	}
	keys, err := auth.New([]auth.Key{{Key: adminKey, Tenants: []string{"*"}, Admin: true}})
	if err != nil {
		t.Fatal(err)
	}
	m, err := Start(Config{
		Self: self, Peers: peers, Join: join,
		Shards: 4, ReplicationFactor: 2, DataDir: dir, Store: store,
		Default:    engine.IndexSpec{Dim: 2, Metric: "l2", Index: "hnsw"},
		Keys:       keys,
		TLS:        tlsCfg,
		DownAfter:  testDownAfter,
		AckTimeout: testAckTimeout,
		// Slower than the package defaults: a 50ms lease lapses on a busy CI
		// runner and calls fail with "no cluster leader" mid-test.
		Timeouts:       raft.Timeouts{Heartbeat: 400 * time.Millisecond, Election: 400 * time.Millisecond, LeaderLease: 200 * time.Millisecond, Commit: 10 * time.Millisecond},
		HealthInterval: 100 * time.Millisecond,
	})
	if err != nil {
		t.Fatal(err)
	}
	ln, err := net.Listen("tcp", self.API)
	if err != nil {
		t.Fatal(err)
	}
	svc := grpcapi.New(store)
	svc.RequireKeys(keys)
	svc.ServeCluster(m)
	srv := grpc.NewServer(grpc.UnaryInterceptor(auth.UnaryServerInterceptor()))
	pb.RegisterNuclaDBServer(srv, svc)
	healthpb.RegisterHealthServer(srv, health.NewServer())
	go func() { _ = srv.Serve(ln) }()
	stopped := false
	n := &testNode{m: m, keys: keys}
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
	deadline := time.Now().Add(30 * time.Second)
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

// client talks to a node's API the way a user does, with an API key.
func client(t *testing.T, addr string, key string) pb.NuclaDBClient {
	t.Helper()
	opts := []grpc.DialOption{
		grpc.WithPerRPCCredentials(auth.Bearer(key)),
		grpc.WithTransportCredentials(insecure.NewCredentials()),
	}
	conn, err := grpc.NewClient(addr, opts...)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { conn.Close() })
	return pb.NewNuclaDBClient(conn)
}

func countIs(ctx context.Context, c pb.NuclaDBClient, tenant string, want int64) error {
	resp, err := c.Count(ctx, &pb.CountRequest{TenantId: tenant})
	if err != nil {
		return err
	}
	if resp.GetCount() != want {
		return fmt.Errorf("count %d, want %d", resp.GetCount(), want)
	}
	return nil
}

func assigned(m *Member, shards int) error {
	st := m.State()
	for s := range shards {
		if st.ShardLeader[s] == "" || len(st.ShardReplicas[s]) == 0 {
			return fmt.Errorf("shard %d not assigned: %+v", s, st)
		}
	}
	return nil
}

func TestClusterLifecycle(t *testing.T) {
	ca, err := clustertls.NewCA(time.Hour)
	if err != nil {
		t.Fatal(err)
	}
	cert, _, _, err := ca.Issue("node", []string{"127.0.0.1"}, time.Hour)
	if err != nil {
		t.Fatal(err)
	}
	tlsCfg := clustertls.Config(cert, ca.Pool())
	ctx := context.Background()

	peers := []Peer{newPeer(t, "n0"), newPeer(t, "n1"), newPeer(t, "n2")}
	nodes := map[string]*testNode{}
	for _, p := range peers {
		nodes[p.ID] = startNode(t, p, peers, nil, tlsCfg)
	}
	eventually(t, "shards assigned", func() error { return assigned(nodes["n0"].m, 4) })

	api := map[string]pb.NuclaDBClient{}
	for _, p := range peers {
		api[p.ID] = client(t, p.API, adminKey)
	}
	vec := func(i int, tenant string) *pb.Vector {
		return &pb.Vector{Id: strconv.Itoa(i), Values: []float32{float32(i), 1}, TenantId: tenant}
	}

	// Tenants and data, written through one node and read through another.
	if _, err := api["n1"].CreateTenant(ctx, &pb.CreateTenantRequest{TenantId: "acme", Dim: 2, Metric: pb.DistanceMetric_DISTANCE_METRIC_L2}); err != nil {
		t.Fatal(err)
	}
	var batch []*pb.Vector
	for i := range 40 {
		batch = append(batch, vec(i, ""), vec(i, "acme"))
	}
	// No retry: CreateTenant returns once every shard can take writes.
	if _, err := api["n0"].BatchUpsert(ctx, &pb.BatchUpsertRequest{Vectors: batch}); err != nil {
		t.Fatal(err)
	}
	if err := countIs(ctx, api["n2"], "acme", 40); err != nil {
		t.Fatal(err)
	}
	// Batch reads and vectors in search results cross shards too.
	got, err := api["n2"].GetBatch(ctx, &pb.GetBatchRequest{TenantId: "acme", Ids: []string{"7", "999", "21"}})
	if err != nil || len(got.GetVectors()) != 2 || got.GetVectors()[0].GetId() != "7" ||
		!slices.Equal(got.GetVectors()[1].GetValues(), []float32{21, 1}) || !slices.Equal(got.GetMissing(), []string{"999"}) {
		t.Fatalf("get batch: %v, %v", got, err)
	}
	sb, err := api["n1"].SearchBatch(ctx, &pb.SearchBatchRequest{Searches: []*pb.SearchRequest{
		{TenantId: "acme", Query: []float32{5, 1}, TopK: 1, WithVectors: true},
		{TenantId: "acme", Query: []float32{30, 1}, TopK: 1},
	}})
	if err != nil || len(sb.GetResults()) != 2 || sb.GetResults()[1].GetMatches()[0].GetId() != "30" ||
		!slices.Equal(sb.GetResults()[0].GetMatches()[0].GetValues(), []float32{5, 1}) {
		t.Fatalf("search batch: %v, %v", sb, err)
	}
	list, err := api["n2"].List(ctx, &pb.ListRequest{TenantId: "acme", PageSize: 30})
	if err != nil || len(list.GetIds()) != 30 || list.GetIds()[0] != "0" || list.GetNextPageToken() == "" {
		t.Fatalf("list: %v, %v", list, err)
	}
	rest, err := api["n1"].List(ctx, &pb.ListRequest{TenantId: "acme", PageSize: 30, PageToken: list.GetNextPageToken()})
	if err != nil || len(rest.GetIds()) != 10 || rest.GetNextPageToken() != "" {
		t.Fatalf("second page: %v, %v", rest, err)
	}
	tenants, err := api["n0"].ListTenants(ctx, &pb.ListTenantsRequest{})
	if err != nil || len(tenants.GetTenants()) != 2 || tenants.GetTenants()[0].GetVectorCount() != 40 {
		t.Fatalf("list tenants: %v, %v", tenants, err)
	}
	if _, err := api["n0"].CreateTenant(ctx, &pb.CreateTenantRequest{TenantId: "acme"}); err == nil {
		t.Fatal("created acme twice")
	}

	// Filtered listing and delete by filter reach every shard.
	var tagged []*pb.Vector
	for i := 200; i < 210; i++ {
		v := vec(i, "acme")
		v.Metadata = map[string]string{"batch": "tmp"}
		v.Text = "temporary note " + strconv.Itoa(i)
		v.NamedVectors = map[string]*pb.DenseVector{"title": {Values: []float32{float32(i - 199), 1}}}
		if i == 205 {
			v.Text = "the one about raft elections"
		}
		tagged = append(tagged, v)
	}
	if _, err := api["n0"].BatchUpsert(ctx, &pb.BatchUpsertRequest{Vectors: tagged}); err != nil {
		t.Fatal(err)
	}
	tmp := []*pb.MetadataFilter{{Key: "batch", Value: "tmp"}}
	fl, err := api["n2"].List(ctx, &pb.ListRequest{TenantId: "acme", Filters: tmp, PageSize: 6})
	if err != nil || len(fl.GetIds()) != 6 || fl.GetIds()[0] != "200" || fl.GetNextPageToken() == "" {
		t.Fatalf("filtered list: %v, %v", fl, err)
	}
	// Text search fans out to every shard like a dense one.
	ts, err := api["n2"].Search(ctx, &pb.SearchRequest{TenantId: "acme", TextQuery: "raft", TopK: 3})
	if err != nil || len(ts.GetMatches()) != 1 || ts.GetMatches()[0].GetId() != "205" {
		t.Fatalf("text search across shards: %v, %v", ts, err)
	}
	ts, err = api["n0"].Search(ctx, &pb.SearchRequest{TenantId: "acme", TextQuery: "note", TopK: 20})
	if err != nil || len(ts.GetMatches()) != 9 {
		t.Fatalf("text search for note: %d matches, %v", len(ts.GetMatches()), err)
	}
	// Named vectors are stored and searched on every shard.
	ns, err := api["n0"].Search(ctx, &pb.SearchRequest{TenantId: "acme", Query: []float32{10, 1}, VectorName: "title", TopK: 3})
	if err != nil || len(ns.GetMatches()) != 3 || ns.GetMatches()[0].GetId() != "209" {
		t.Fatalf("named search across shards: %v, %v", ns, err)
	}
	gs, err := api["n1"].Search(ctx, &pb.SearchRequest{TenantId: "acme", TextQuery: "note", TopK: 5, GroupBy: "batch", GroupSize: 4})
	if err != nil || len(gs.GetGroups()) != 1 || len(gs.GetGroups()[0].GetMatches()) != 4 {
		t.Fatalf("group_by across shards: %v, %v", gs, err)
	}
	del, err := api["n1"].DeleteByFilter(ctx, &pb.DeleteByFilterRequest{TenantId: "acme", Filters: tmp})
	if err != nil || del.GetDeleted() != 10 {
		t.Fatalf("delete by filter: %v, %v", del, err)
	}
	if err := countIs(ctx, api["n2"], "acme", 40); err != nil {
		t.Fatal(err)
	}

	// A key issued on one node works on another.
	// Issuing needs a Raft leader; during an election it says to try again.
	var key string
	eventually(t, "key issued", func() (err error) {
		key, _, err = nodes["n0"].keys.Issue("app", []string{"acme"}, false, 0)
		return err
	})
	appOnN2 := client(t, peers[2].API, key)
	eventually(t, "issued key reaches n2", func() error { return countIs(ctx, appOnN2, "acme", 40) })
	if _, err := appOnN2.Count(ctx, &pb.CountRequest{}); err == nil {
		t.Fatal("acme's key read the default tenant")
	}

	// A revoke and two issues on different members must all survive.
	issued := nodes["n0"].keys.List()
	if len(issued) != 1 {
		t.Fatalf("issued keys before concurrent mutations: got %d, want 1", len(issued))
	}
	startMutations := make(chan struct{})
	mutationErrors := make(chan error, len(peers))
	for i, peer := range peers {
		go func() {
			<-startMutations
			if i == 0 {
				_, err := api[peer.ID].RevokeAPIKey(ctx, &pb.RevokeAPIKeyRequest{Id: issued[0].ID})
				mutationErrors <- err
				return
			}
			_, _, err := nodes[peer.ID].keys.Issue(peer.ID, []string{"acme"}, false, 0)
			mutationErrors <- err
		}()
	}
	close(startMutations)
	for range peers {
		if err := <-mutationErrors; err != nil {
			t.Fatal(err)
		}
	}
	eventually(t, "all members see both new keys and the revoke", func() error {
		for _, peer := range peers {
			keys := nodes[peer.ID].keys.List()
			names := make([]string, 0, len(keys))
			for _, key := range keys {
				names = append(names, key.Name)
			}
			slices.Sort(names)
			if !slices.Equal(names, []string{"n1", "n2"}) {
				return fmt.Errorf("%s has keys %v, want [n1 n2]", peer.ID, names)
			}
		}
		return nil
	})
	if _, err := api["n2"].RevokeAPIKey(ctx, &pb.RevokeAPIKeyRequest{Id: issued[0].ID}); status.Code(err) != codes.NotFound {
		t.Fatalf("revoke missing key through n2: got %v, want NotFound", err)
	}

	// Kill the node leading shard 0. Everything stays readable, and once
	// its shards have new copies, writes are confirmed again.
	victim := nodes["n0"].m.State().ShardLeader[0]
	nodes[victim].stop()
	delete(nodes, victim)
	var alive []string
	for id := range nodes {
		alive = append(alive, id)
	}
	c := api[alive[0]]
	eventually(t, "reads after the kill", func() error { return countIs(ctx, c, "acme", 40) })
	eventually(t, "confirmed write after the kill", func() error {
		_, err := c.BatchUpsert(ctx, &pb.BatchUpsertRequest{Vectors: []*pb.Vector{vec(100, ""), vec(100, "acme")}})
		return err
	})
	eventually(t, "count after the kill", func() error { return countIs(ctx, c, "", 41) })

	// A new node joins; shards move to it without losing anything.
	n3 := newPeer(t, "n3")
	nodes["n3"] = startNode(t, n3, nil, []string{peers[0].Repl, peers[1].Repl, peers[2].Repl}, tlsCfg)
	eventually(t, "n3 leads a shard", func() error {
		st := nodes[alive[0]].m.State()
		for s := range 4 {
			if st.ShardLeader[s] == "n3" {
				return nil
			}
		}
		return fmt.Errorf("n3 leads nothing yet: %v", st.ShardLeader)
	})
	api["n3"] = client(t, n3.API, adminKey)
	eventually(t, "count through n3", func() error { return countIs(ctx, api["n3"], "acme", 41) })

	// One of the original nodes leaves; its shards move first.
	leaving := alive[1]
	if err := nodes[alive[0]].m.Leave(ctx, leaving); err != nil {
		t.Fatal(err)
	}
	eventually(t, "leaving node removed", func() error {
		if st := nodes["n3"].m.State(); st.Nodes[leaving] != "" {
			return fmt.Errorf("%s still in the cluster: leaders %v replicas %v moving %v draining %v nodes %v raft leader %s", leaving, st.ShardLeader, st.ShardReplicas, st.Moving, st.Draining, st.Nodes, nodes["n3"].m.node.Leader())
		}
		return nil
	})
	nodes[leaving].stop()
	eventually(t, "count after the leave", func() error { return countIs(ctx, api["n3"], "acme", 41) })
	res, err := api["n3"].Search(ctx, &pb.SearchRequest{TenantId: "acme", Query: []float32{100, 1}, TopK: 1})
	if err != nil || len(res.GetMatches()) != 1 || res.GetMatches()[0].GetId() != "100" {
		t.Fatalf("search after the leave: %v, %v", res, err)
	}

	// The killed node is still a Raft voter; removing it works without it.
	if err := nodes["n3"].m.Leave(ctx, victim); err != nil {
		t.Fatal(err)
	}
	eventually(t, "dead node removed", func() error {
		st := nodes["n3"].m.State()
		if st.Nodes[victim] != "" || st.Draining[victim] {
			return fmt.Errorf("%s still listed: nodes %v draining %v", victim, st.Nodes, st.Draining)
		}
		return nil
	})
	eventually(t, "count after removing the dead node", func() error { return countIs(ctx, api["n3"], "acme", 41) })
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

// With replica acks, killing a node while writes stream in loses no write
// that a client was told succeeded.
func TestNoConfirmedWriteLostOnKill(t *testing.T) {
	ctx := context.Background()
	peers := []Peer{newPeer(t, "n0"), newPeer(t, "n1"), newPeer(t, "n2")}
	nodes := map[string]*testNode{}
	for _, p := range peers {
		nodes[p.ID] = startNode(t, p, peers, nil, nil)
	}
	eventually(t, "shards assigned", func() error { return assigned(nodes["n0"].m, 4) })
	eventually(t, "default tenant ready", func() error {
		_, err := client(t, peers[0].API, adminKey).Count(ctx, &pb.CountRequest{})
		return err
	})

	// The victim leads the most shards; writers use the other two nodes.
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
	var writeTo []pb.NuclaDBClient
	for _, p := range peers {
		if p.ID != victim {
			writeTo = append(writeTo, client(t, p.API, adminKey))
		}
	}

	var mu sync.Mutex
	var confirmed []string
	stop := make(chan struct{})
	var wg sync.WaitGroup
	for w := range 8 {
		wg.Add(1)
		go func() {
			defer wg.Done()
			c := writeTo[w%len(writeTo)]
			for i := 0; ; i++ {
				select {
				case <-stop:
					return
				default:
				}
				id := strconv.Itoa(w*1_000_000 + i)
				wctx, cancel := context.WithTimeout(ctx, 3*time.Second)
				_, err := c.Insert(wctx, &pb.InsertRequest{Vector: &pb.Vector{Id: id, Values: []float32{float32(i), float32(w)}}})
				cancel()
				if err == nil {
					mu.Lock()
					confirmed = append(confirmed, id)
					mu.Unlock()
				}
			}
		}()
	}
	time.Sleep(time.Second)
	nodes[victim].stop()
	time.Sleep(4 * time.Second)
	close(stop)
	wg.Wait()

	mu.Lock()
	defer mu.Unlock()
	if len(confirmed) < 100 {
		t.Fatalf("only %d writes confirmed", len(confirmed))
	}
	reader := writeTo[0]
	for _, id := range confirmed {
		eventually(t, "confirmed write "+id+" readable", func() error {
			_, err := reader.Get(ctx, &pb.GetRequest{Id: id})
			return err
		})
	}
	t.Logf("%d confirmed writes, all readable after killing %s", len(confirmed), victim)
}

// A restarted node replays its Raft log before it knows which shard
// copies it holds. Partway through, the default tenant exists but no shard
// has a leader yet; a node that took that for its final state deleted
// every copy it had.
func TestFullRestartKeepsData(t *testing.T) {
	ctx := context.Background()
	peers := []Peer{newPeer(t, "n0"), newPeer(t, "n1"), newPeer(t, "n2")}
	dirs := map[string]string{}
	nodes := map[string]*testNode{}
	for _, p := range peers {
		dirs[p.ID] = t.TempDir()
		nodes[p.ID] = startNodeIn(t, dirs[p.ID], p, peers, nil, nil)
	}
	eventually(t, "shards assigned", func() error { return assigned(nodes["n0"].m, 4) })
	c := client(t, peers[0].API, adminKey)
	const n = 200
	for i := range n {
		eventually(t, "insert", func() error {
			_, err := c.Insert(ctx, &pb.InsertRequest{Vector: &pb.Vector{Id: strconv.Itoa(i), Values: []float32{float32(i), 1}}})
			return err
		})
	}

	for _, p := range peers {
		nodes[p.ID].stop()
	}
	// Start waits for a Raft quorum, so the three come up together.
	var mu sync.Mutex
	var wg sync.WaitGroup
	for _, p := range peers {
		wg.Go(func() {
			n := startNodeIn(t, dirs[p.ID], p, peers, nil, nil)
			mu.Lock()
			nodes[p.ID] = n
			mu.Unlock()
		})
	}
	wg.Wait()
	for _, p := range peers {
		c := client(t, p.API, adminKey)
		eventually(t, p.ID+" serves every vector", func() error { return countIs(ctx, c, "", n) })
	}
	// Copies were dropped a moment after the restart, so keep checking.
	for range 20 {
		for _, p := range peers {
			if err := countIs(ctx, client(t, p.API, adminKey), "", n); err != nil {
				t.Fatalf("%s after restart: %v", p.ID, err)
			}
		}
		time.Sleep(100 * time.Millisecond)
	}
}

// With a long DownAfter, a shard whose only replica dies must still take
// writes: they wait for a replica's confirmation, so the cluster copies
// the shard to a healthy node instead of waiting out DownAfter.
func TestWritesContinueWhenOnlyReplicaDies(t *testing.T) {
	testDownAfter = time.Hour
	t.Cleanup(func() { testDownAfter = time.Second })
	ctx := context.Background()
	peers := []Peer{newPeer(t, "n0"), newPeer(t, "n1"), newPeer(t, "n2")}
	nodes := map[string]*testNode{}
	for _, p := range peers {
		nodes[p.ID] = startNode(t, p, peers, nil, nil)
	}
	eventually(t, "shards assigned", func() error { return assigned(nodes["n0"].m, 4) })

	// The victim is the only replica of some shard it doesn't lead.
	st := nodes["n0"].m.State()
	victim := ""
	for shard := range 4 {
		if r := st.ShardReplicas[shard]; len(r) == 1 {
			victim = r[0]
			break
		}
	}
	if victim == "" {
		t.Fatalf("no shard with one replica: %+v", st)
	}
	var c pb.NuclaDBClient
	for _, p := range peers {
		if p.ID != victim {
			c = client(t, p.API, adminKey)
		}
	}
	nodes[victim].stop()

	// Every shard takes a write again well before DownAfter.
	deadline := time.Now().Add(20 * time.Second)
	for i := range 40 {
		for {
			wctx, cancel := context.WithTimeout(ctx, 3*time.Second)
			_, err := c.Insert(wctx, &pb.InsertRequest{Vector: &pb.Vector{Id: strconv.Itoa(i), Values: []float32{float32(i), 1}}})
			cancel()
			if err == nil {
				break
			}
			if time.Now().After(deadline) {
				t.Fatalf("write %d still failing with %s down: %v", i, victim, err)
			}
			time.Sleep(100 * time.Millisecond)
		}
	}
}

// A read on a shard's leader never sees a write no replica has confirmed:
// a failover could still lose it, so the key would appear and then vanish.
// Two nodes, so with one stopped there is nowhere to add a new replica and
// the write stays unconfirmed.
func TestNoReadOfUnconfirmedWrite(t *testing.T) {
	testDownAfter, testAckTimeout = time.Hour, 300*time.Millisecond
	t.Cleanup(func() { testDownAfter, testAckTimeout = time.Second, 2*time.Second })
	ctx := context.Background()
	peers := []Peer{newPeer(t, "n0"), newPeer(t, "n1")}
	nodes := map[string]*testNode{}
	for _, p := range peers {
		nodes[p.ID] = startNode(t, p, peers, nil, nil)
	}
	eventually(t, "shards assigned", func() error { return assigned(nodes["n0"].m, 4) })

	// A shard n0 leads, with n1 its replica; id lands on it.
	shard := -1
	eventually(t, "a shard led by n0", func() error {
		st := nodes["n0"].m.State()
		for s := range 4 {
			if st.ShardLeader[s] == "n0" && slices.Equal(st.ShardReplicas[s], []string{"n1"}) {
				shard = s
				return nil
			}
		}
		return fmt.Errorf("none yet: %v %v", st.ShardLeader, st.ShardReplicas)
	})
	id := 0
	for router.ShardFor(uint64(id), 4) != shard {
		id++
	}
	c := client(t, peers[0].API, adminKey)
	nodes["n1"].stop()

	wctx, cancel := context.WithTimeout(ctx, 2*time.Second)
	defer cancel()
	if _, err := c.Insert(wctx, &pb.InsertRequest{Vector: &pb.Vector{Id: strconv.Itoa(id), Values: []float32{1, 1}}}); err == nil {
		t.Fatal("write confirmed with its only replica down")
	}
	rctx, cancel := context.WithTimeout(ctx, 2*time.Second)
	defer cancel()
	if _, err := c.Get(rctx, &pb.GetRequest{Id: strconv.Itoa(id)}); err == nil {
		t.Fatal("read returned a write no replica confirmed")
	} else if code := status.Code(err); code != codes.Unavailable && code != codes.DeadlineExceeded {
		t.Fatalf("read of an unconfirmed write: %v, want Unavailable", err)
	}
}
