package grpc

import (
	"context"
	"fmt"
	"strings"
	"testing"
	"time"

	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/metadata"
	"google.golang.org/grpc/status"

	"github.com/Rakshit-gen/nucladb/internal/auth"
	"github.com/Rakshit-gen/nucladb/internal/engine"
	"github.com/Rakshit-gen/nucladb/internal/index/hnsw"
	pb "github.com/Rakshit-gen/nucladb/proto/nucladbv1"
)

// fakeCluster records routed calls and treats "shard-0" as a local shard
// of the default tenant that this node leads unless refuse is set.
type fakeCluster struct {
	pb.UnimplementedNuclaDBServer
	keys    []string
	refuse  bool
	after   int
	created []string
}

func (f *fakeCluster) Insert(ctx context.Context, req *pb.InsertRequest) (*pb.InsertResponse, error) {
	md, _ := metadata.FromOutgoingContext(ctx)
	f.keys = append(f.keys, strings.Join(md.Get("authorization"), ","))
	return &pb.InsertResponse{Id: req.GetVector().GetId()}, nil
}

func (f *fakeCluster) BatchUpsert(_ context.Context, req *pb.BatchUpsertRequest) (*pb.BatchUpsertResponse, error) {
	return &pb.BatchUpsertResponse{Upserted: int64(len(req.GetVectors()))}, nil
}

func (f *fakeCluster) CreateTenant(_ context.Context, req *pb.CreateTenantRequest) (*pb.CreateTenantResponse, error) {
	f.created = append(f.created, req.GetTenantId())
	return &pb.CreateTenantResponse{}, nil
}

func (f *fakeCluster) ShardOf(id string) (string, bool) { return "default", id == "shard-0" }

func (f *fakeCluster) BeforeWrite(context.Context, string) (func(), error) {
	if f.refuse {
		return nil, status.Error(codes.FailedPrecondition, "not the leader")
	}
	return func() {}, nil
}

func (f *fakeCluster) AfterWrite(context.Context, string) error { f.after++; return nil }

func (f *fakeCluster) BeforeRead(context.Context, string) (func(), error) { return func() {}, nil }

func TestServeCluster(t *testing.T) {
	store, err := engine.OpenStore(t.TempDir(), hnsw.Config{Dim: 2, Metric: hnsw.L2(), Seed: 1})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { store.Close() })
	if err := store.CreateTenant("shard-0", engine.Quota{}); err != nil {
		t.Fatal(err)
	}
	keys, err := auth.New([]auth.Key{
		{Key: "default-only-key-0123456789", Tenants: []string{"default"}},
		{Key: "admin-key-0123456789abcdef", Tenants: []string{"*"}, Admin: true},
	})
	if err != nil {
		t.Fatal(err)
	}
	svc := New(store)
	svc.RequireKeys(keys)
	fake := &fakeCluster{}
	svc.ServeCluster(fake)

	user := auth.WithKey(context.Background(), "default-only-key-0123456789")
	admin := auth.WithKey(context.Background(), "admin-key-0123456789abcdef")
	vec := func(tenant string) *pb.Vector {
		return &pb.Vector{Id: "1", Values: []float32{1, 0}, TenantId: tenant}
	}

	if _, err := svc.Insert(context.Background(), &pb.InsertRequest{Vector: vec("")}); status.Code(err) != codes.Unauthenticated {
		t.Fatalf("no key: %v", err)
	}
	if _, err := svc.Insert(user, &pb.InsertRequest{Vector: vec("")}); err != nil {
		t.Fatal(err)
	}
	if len(fake.keys) != 1 || fake.keys[0] != "Bearer default-only-key-0123456789" {
		t.Fatalf("routed call carried %q, want the caller's key", fake.keys)
	}

	// A shard tenant is served here, to a key for its cluster tenant, and
	// goes through the write checks.
	if _, err := svc.Insert(user, &pb.InsertRequest{Vector: vec("shard-0")}); err != nil {
		t.Fatal(err)
	}
	if _, _, err := store.Get("shard-0", 1); err != nil {
		t.Fatalf("shard tenant write not stored locally: %v", err)
	}
	if len(fake.keys) != 1 || fake.after != 1 {
		t.Fatalf("shard write: routed %d, after-write checks %d", len(fake.keys)-1, fake.after)
	}
	fake.refuse = true
	if _, err := svc.Insert(user, &pb.InsertRequest{Vector: vec("shard-0")}); status.Code(err) != codes.FailedPrecondition {
		t.Fatalf("write to a shard this node doesn't lead: %v", err)
	}
	if _, err := svc.Delete(user, &pb.DeleteRequest{Id: "1", TenantId: "shard-0"}); status.Code(err) != codes.FailedPrecondition {
		t.Fatalf("delete on a shard this node doesn't lead: %v", err)
	}
	fake.refuse = false

	resp, err := svc.BatchUpsert(user, &pb.BatchUpsertRequest{Vectors: []*pb.Vector{vec(""), vec("shard-0"), vec("default")}})
	if err != nil || resp.GetUpserted() != 3 {
		t.Fatalf("mixed batch: %v, %v", resp, err)
	}

	if _, err := svc.CreateTenant(user, &pb.CreateTenantRequest{TenantId: "acme"}); status.Code(err) != codes.PermissionDenied {
		t.Fatalf("non-admin create tenant: %v", err)
	}
	if _, err := svc.CreateTenant(admin, &pb.CreateTenantRequest{TenantId: "acme"}); err != nil || len(fake.created) != 1 {
		t.Fatalf("admin create tenant: %v, routed %v", err, fake.created)
	}
	// The fake has no List, so Unimplemented shows the call was routed.
	if _, err := svc.List(user, &pb.ListRequest{}); status.Code(err) != codes.Unimplemented {
		t.Fatalf("list should go to the cluster: %v", err)
	}
}

func TestExpensiveSearchReservationKeepsLightAdmissionAvailable(t *testing.T) {
	s := NewWithExpensiveSearchLimit(nil, 2)
	releaseHeavy, err := s.admitHeavySearch(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	defer releaseHeavy()

	releaseSecond, err := s.admitHeavySearch(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	defer releaseSecond()
	if len(s.heavyActive) != 2 {
		t.Fatal("both configured execution slots should be occupied")
	}

	if !expensiveSearch(&pb.SearchRequest{TextQuery: "common", TopK: 10}) ||
		!expensiveSearch(&pb.SearchRequest{EfSearch: 1024, TopK: 10}) ||
		expensiveSearch(&pb.SearchRequest{EfSearch: 64, TopK: 10}) {
		t.Fatal("unexpected classification of the benchmark queries")
	}
	releaseLight, err := s.admitSearch(context.Background(), "light", false)
	if err != nil {
		t.Fatalf("heavy work blocked light admission: %v", err)
	}
	releaseLight()

	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	if _, err := s.admitHeavySearch(ctx); status.Code(err) != codes.Canceled {
		t.Fatalf("cancelled queue entry: got %v", err)
	}
	if len(s.heavyPending) != 0 {
		t.Fatal("cancelled request leaked a queue position")
	}
}

func TestMaximumExpensiveSearchLimitReservesOneLocalSlot(t *testing.T) {
	s := NewWithExpensiveSearchLimit(nil, MaxExpensiveSearchLimit)
	for i := range MaxExpensiveSearchLimit {
		releaseHeavy, err := s.admitHeavySearch(context.Background())
		if err != nil {
			t.Fatal(err)
		}
		defer releaseHeavy()
		releaseSearch, err := s.admitSearch(context.Background(), fmt.Sprintf("heavy-%d", i), false)
		if err != nil {
			t.Fatal(err)
		}
		defer releaseSearch()
	}
	releaseLight, err := s.admitSearch(context.Background(), "light", false)
	if err != nil {
		t.Fatalf("no local slot left for light work: %v", err)
	}
	defer releaseLight()

	if _, err := s.admitSearch(context.Background(), "another-tenant", false); status.Code(err) != codes.ResourceExhausted {
		t.Fatalf("admitted a search above the overall limit: %v", err)
	}
}

func TestLocalSearchWaitsForSlot(t *testing.T) {
	s := New(nil)
	var release []func()
	for range 32 {
		r, err := s.admitSearch(context.Background(), "t", false)
		if err != nil {
			t.Fatal(err)
		}
		release = append(release, r)
	}
	// Routed fan-out has its own slots.
	r, err := s.admitSearch(context.Background(), "t", true)
	if err != nil {
		t.Fatal(err)
	}
	r()
	start := time.Now()
	go func() {
		time.Sleep(50 * time.Millisecond)
		release[0]()
	}()
	r, err = s.admitSearch(context.Background(), "t", false)
	if err != nil {
		t.Fatalf("local search did not get the freed slot: %v", err)
	}
	if time.Since(start) < 40*time.Millisecond {
		t.Fatal("admitted before a slot was free")
	}
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	if _, err := s.admitSearch(ctx, "t", false); status.Code(err) != codes.Canceled {
		t.Fatalf("cancelled wait: got %v", err)
	}
	r()
	for _, r := range release[1:] {
		r()
	}
	if s.searchFreed != nil || len(s.searchByTenant) != 0 {
		t.Fatal("slots or waiters leaked")
	}
}
