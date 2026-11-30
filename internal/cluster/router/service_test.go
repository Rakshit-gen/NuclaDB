package router

import (
	"context"
	"net"
	"slices"
	"strconv"
	"sync/atomic"
	"testing"
	"time"

	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	grpcimpl "github.com/Rakshit-gen/nucladb/internal/api/grpc"
	"github.com/Rakshit-gen/nucladb/internal/api/writeoutcome"
	"github.com/Rakshit-gen/nucladb/internal/engine"
	"github.com/Rakshit-gen/nucladb/internal/index/hnsw"
	pb "github.com/Rakshit-gen/nucladb/proto/nucladbv1"
)

// Service spreads the default tenant's vectors over each owner's shard
// tenant and answers reads by asking the right shards.
func TestServiceRoutesToShardTenants(t *testing.T) {
	const numShards = 2
	stores := make([]*engine.Store, numShards)
	addrs := make([]string, numShards)
	for i := range stores {
		store, err := engine.OpenStore(t.TempDir(), hnsw.Config{Dim: 4, Metric: hnsw.L2(), Seed: 1})
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() { _ = store.Close() })
		for _, tenant := range []string{"default", "acme"} {
			if err := store.CreateTenant(ShardTenant(tenant, i), engine.Quota{}); err != nil {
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
		stores[i], addrs[i] = store, ln.Addr().String()
	}
	svc := NewService(&fakeResolver{addrs: addrs})
	t.Cleanup(func() { _ = svc.Close() })
	ctx := context.Background()

	var vecs []*pb.Vector
	for i := 0; i < 20; i++ {
		vecs = append(vecs, &pb.Vector{
			Id:       strconv.Itoa(i),
			Values:   []float32{float32(i), 0, 0, 0},
			Metadata: map[string]string{"n": strconv.Itoa(100 + i)},
		})
	}
	if _, err := svc.BatchUpsert(ctx, &pb.BatchUpsertRequest{Vectors: vecs[1:]}); err != nil {
		t.Fatal(err)
	}
	if _, err := svc.Insert(ctx, &pb.InsertRequest{Vector: vecs[0]}); err != nil {
		t.Fatal(err)
	}
	for i := 0; i < 20; i++ {
		shard := ShardFor(uint64(i), numShards)
		if _, _, err := stores[shard].Get(ShardTenant("default", shard), uint64(i)); err != nil {
			t.Fatalf("id %d not in shard %d's tenant: %v", i, shard, err)
		}
	}

	if resp, err := svc.Count(ctx, &pb.CountRequest{}); err != nil || resp.GetCount() != 20 {
		t.Fatalf("count: %v, %v", resp, err)
	}
	if _, err := svc.UpdateMetadata(ctx, &pb.UpdateMetadataRequest{Id: "7", Metadata: map[string]string{"n": "1"}}); err != nil {
		t.Fatal(err)
	}
	got, err := svc.Get(ctx, &pb.GetRequest{Id: "7"})
	if err != nil || got.GetVector().GetMetadata()["n"] != "1" || got.GetVector().GetTenantId() != "" {
		t.Fatalf("get after update: %v, %v", got, err)
	}
	if _, err := svc.Delete(ctx, &pb.DeleteRequest{Id: "3"}); err != nil {
		t.Fatal(err)
	}

	// The filter's op reaches the shards: ids 15..19 have n >= 115, and
	// numbers compare as numbers.
	res, err := svc.Search(ctx, &pb.SearchRequest{
		Query: []float32{0, 0, 0, 0}, TopK: 10,
		Filters: []*pb.MetadataFilter{{Key: "n", Op: pb.FilterOp_FILTER_OP_GTE, Value: "115"}},
	})
	if err != nil || len(res.GetMatches()) != 5 || res.GetMatches()[0].GetId() != "15" {
		t.Fatalf("filtered search: %v, %v", res, err)
	}
	res, err = svc.Search(ctx, &pb.SearchRequest{Query: []float32{2.9, 0, 0, 0}, TopK: 2})
	if err != nil || len(res.GetMatches()) != 2 || res.GetMatches()[0].GetId() != "2" || res.GetMatches()[1].GetId() != "4" {
		t.Fatalf("search across shards after delete of 3: %v, %v", res, err)
	}

	// Another tenant's vectors land in that tenant's shards, and List
	// pages through every shard in id order.
	for i := range 5 {
		if _, err := svc.Insert(ctx, &pb.InsertRequest{Vector: &pb.Vector{Id: strconv.Itoa(i), Values: []float32{1, 0, 0, 0}, TenantId: "acme"}}); err != nil {
			t.Fatal(err)
		}
	}
	if resp, err := svc.Count(ctx, &pb.CountRequest{TenantId: "acme"}); err != nil || resp.GetCount() != 5 {
		t.Fatalf("acme count: %v, %v", resp, err)
	}
	var ids []string
	token := ""
	for {
		page, err := svc.List(ctx, &pb.ListRequest{PageSize: 7, PageToken: token})
		if err != nil {
			t.Fatal(err)
		}
		ids = append(ids, page.GetIds()...)
		if token = page.GetNextPageToken(); token == "" {
			break
		}
	}
	if len(ids) != 19 || ids[0] != "0" || ids[3] != "4" || ids[18] != "19" {
		t.Fatalf("listed %v", ids)
	}

	// A down shard fails the search instead of returning half the data.
	down := NewService(&fakeResolver{addrs: []string{addrs[0], deadAddr(t)}})
	t.Cleanup(func() { _ = down.Close() })
	if _, err := down.Search(ctx, &pb.SearchRequest{Query: []float32{0, 0, 0, 0}, TopK: 1}); status.Code(err) != codes.Unavailable {
		t.Fatalf("search with a shard down: %v, want Unavailable", err)
	}
	if _, err := svc.Get(ctx, &pb.GetRequest{Id: ""}); status.Code(err) != codes.InvalidArgument {
		t.Fatalf("empty id: %v", err)
	}

	// String ids route, read, list and search by their own name.
	for _, id := range []string{"doc-a", "doc-b", "9f86d081-884c-4d63-a45b-7ea5c2d1e1f0"} {
		if _, err := svc.Insert(ctx, &pb.InsertRequest{Vector: &pb.Vector{Id: id, Values: []float32{9, 9, 9, 9}, TenantId: "acme"}}); err != nil {
			t.Fatalf("insert %q: %v", id, err)
		}
	}
	if got, err := svc.Get(ctx, &pb.GetRequest{Id: "doc-b", TenantId: "acme"}); err != nil || got.GetVector().GetId() != "doc-b" {
		t.Fatalf("get doc-b: %v %v", got, err)
	}
	res, err = svc.Search(ctx, &pb.SearchRequest{Query: []float32{9, 9, 9, 9}, TopK: 3, TenantId: "acme"})
	if err != nil || len(res.GetMatches()) != 3 {
		t.Fatalf("string id search: %v %v", res, err)
	}
	for _, m := range res.GetMatches() {
		if _, err := strconv.ParseUint(m.GetId(), 10, 64); err == nil {
			t.Fatalf("search returned the internal number %s instead of the string id", m.GetId())
		}
	}
	page, err := svc.List(ctx, &pb.ListRequest{TenantId: "acme"})
	if err != nil || len(page.GetIds()) != 8 || !slices.Contains(page.GetIds(), "doc-a") {
		t.Fatalf("acme list: %v %v", page.GetIds(), err)
	}
}

func TestIsShardTenant(t *testing.T) {
	for id, want := range map[string]bool{
		"shard-0": true, "shard-12": true, ShardTenant("default", 3): true, "shard-2@acme": true, ShardTenant("acme", 1): true,
		"shard-": false, "shard-x": false, "shard--1": false, "shard-01": false, "shard-1@": false, "default": false, "": false,
	} {
		if IsShardTenant(id) != want {
			t.Errorf("IsShardTenant(%q) = %v", id, !want)
		}
	}
}

type shardBatchRPC struct {
	pb.UnimplementedNuclaDBServer
	upsert func() error
}

func (s *shardBatchRPC) BatchUpsert(_ context.Context, req *pb.BatchUpsertRequest) (*pb.BatchUpsertResponse, error) {
	if err := s.upsert(); err != nil {
		return nil, err
	}
	return &pb.BatchUpsertResponse{Upserted: int64(len(req.GetVectors()))}, nil
}

func startBatchShard(t *testing.T, upsert func() error) string {
	t.Helper()
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	srv := grpc.NewServer()
	pb.RegisterNuclaDBServer(srv, &shardBatchRPC{upsert: upsert})
	go func() { _ = srv.Serve(ln) }()
	t.Cleanup(srv.Stop)
	return ln.Addr().String()
}

func TestBatchUpsertDoesNotReplayAmbiguousWrite(t *testing.T) {
	var unknownCalls, confirmedCalls, rejectedCalls atomic.Int32
	addrs := []string{
		startBatchShard(t, func() error {
			rejectedCalls.Add(1)
			return writeoutcome.NotStarted(status.Error(codes.ResourceExhausted, "tenant rate limited"))
		}),
		startBatchShard(t, func() error {
			if unknownCalls.Add(1) == 1 {
				return status.Error(codes.Unavailable, "reply lost after storage")
			}
			return nil
		}),
		startBatchShard(t, func() error {
			if confirmedCalls.Add(1) == 1 {
				return writeoutcome.NotStarted(status.Error(codes.Unavailable, "shard moving"))
			}
			return nil
		}),
	}
	svc := NewService(&fakeResolver{addrs: addrs})
	t.Cleanup(func() { _ = svc.Close() })
	svc.retryFor = time.Second
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	vectors := make([]*pb.Vector, len(addrs))
	for id := uint64(0); slices.Contains(vectors, nil); id++ {
		shard := ShardFor(id, len(addrs))
		vectors[shard] = &pb.Vector{Id: strconv.FormatUint(id, 10)}
	}
	_, err := svc.BatchUpsert(ctx, &pb.BatchUpsertRequest{Vectors: vectors})
	if status.Code(err) != codes.Aborted {
		t.Fatalf("status: got %v, want Aborted to prevent a rate-limit retry", err)
	}
	info := writeoutcome.Info(err, writeoutcome.BatchIncomplete)
	if info == nil || info.Metadata["confirmed"] != "1" || info.Metadata["confirmed_indices"] != "2" ||
		info.Metadata["not_started"] != "1" || info.Metadata["not_started_indices"] != "0" || info.Metadata["unknown"] != "1" {
		t.Fatalf("batch outcome: %v", info)
	}
	if unknownCalls.Load() != 1 || confirmedCalls.Load() != 2 || rejectedCalls.Load() != 1 {
		t.Fatalf("attempts: ambiguous=%d, confirmed=%d, rate-limited=%d", unknownCalls.Load(), confirmedCalls.Load(), rejectedCalls.Load())
	}
}
