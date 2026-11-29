package router

import (
	"context"
	"math/rand/v2"
	"net"
	"slices"
	"strconv"
	"testing"

	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"

	grpcimpl "github.com/Rakshit-gen/nucladb/internal/api/grpc"
	"github.com/Rakshit-gen/nucladb/internal/engine"
	"github.com/Rakshit-gen/nucladb/internal/index/hnsw"
	pb "github.com/Rakshit-gen/nucladb/proto/nucladbv1"
)

// serveStore runs a server on a fresh store with the given tenants.
func serveStore(t *testing.T, tenants ...string) (*engine.Store, string) {
	t.Helper()
	store, err := engine.OpenStore(t.TempDir(), hnsw.Config{Dim: 2, Metric: hnsw.L2(), Seed: 1})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = store.Close() })
	for _, tenant := range tenants {
		if err := store.CreateTenant(tenant, engine.Quota{}); err != nil {
			t.Fatal(err)
		}
	}
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	srv := grpc.NewServer()
	pb.RegisterNuclaDBServer(srv, grpcimpl.New(store))
	go func() { _ = srv.Serve(ln) }()
	t.Cleanup(srv.Stop)
	return store, ln.Addr().String()
}

// A hybrid search across shards ranks like the same search on one store.
func TestHybridSearchAcrossShardsMatchesOneStore(t *testing.T) {
	const numShards = 4
	addrs := make([]string, numShards)
	for i := range addrs {
		_, addrs[i] = serveStore(t, ShardTenant("default", i))
	}
	svc := NewService(&fakeResolver{addrs: addrs})
	t.Cleanup(func() { _ = svc.Close() })
	_, one := serveStore(t)
	conn, err := grpc.NewClient(one, grpc.WithTransportCredentials(insecure.NewCredentials()))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = conn.Close() })
	single := pb.NewNuclaDBClient(conn)
	ctx := context.Background()

	// Random values, so no two matches tie and the order is defined.
	r := rand.New(rand.NewPCG(1, 2))
	var vecs []*pb.Vector
	for i := range 200 {
		vecs = append(vecs, &pb.Vector{
			Id:     strconv.Itoa(i),
			Values: []float32{r.Float32() * 10, r.Float32() * 10},
			Sparse: &pb.SparseVector{Indices: []uint32{uint32(i % 7), 10 + uint32(i%5)}, Values: []float32{r.Float32() + 0.1, r.Float32() + 0.1}},
		})
	}
	if _, err := svc.BatchUpsert(ctx, &pb.BatchUpsertRequest{Vectors: vecs}); err != nil {
		t.Fatal(err)
	}
	if _, err := single.BatchUpsert(ctx, &pb.BatchUpsertRequest{Vectors: vecs}); err != nil {
		t.Fatal(err)
	}

	req := &pb.SearchRequest{
		Query: []float32{3, 5}, TopK: 10,
		SparseQuery: &pb.SparseVector{Indices: []uint32{2, 11}, Values: []float32{1, 2}},
	}
	got, err := svc.Search(ctx, req)
	if err != nil {
		t.Fatal(err)
	}
	want, err := single.Search(ctx, req)
	if err != nil {
		t.Fatal(err)
	}
	ids := func(ms []*pb.ScoredVector) []string {
		var out []string
		for _, m := range ms {
			out = append(out, m.GetId())
		}
		return out
	}
	if !slices.Equal(ids(got.GetMatches()), ids(want.GetMatches())) {
		t.Fatalf("across shards %v, on one store %v", ids(got.GetMatches()), ids(want.GetMatches()))
	}
}
