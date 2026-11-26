package grpc

import (
	"context"
	"strings"
	"testing"

	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/metadata"
	"google.golang.org/grpc/status"

	"github.com/Rakshit-gen/nucladb/internal/auth"
	"github.com/Rakshit-gen/nucladb/internal/engine"
	"github.com/Rakshit-gen/nucladb/internal/index/hnsw"
	pb "github.com/Rakshit-gen/nucladb/proto/nucladbv1"
)

// fakeCluster records the key each routed call carried out.
type fakeCluster struct {
	pb.UnimplementedNuclaDBServer
	keys []string
}

func (f *fakeCluster) Insert(ctx context.Context, req *pb.InsertRequest) (*pb.InsertResponse, error) {
	md, _ := metadata.FromOutgoingContext(ctx)
	f.keys = append(f.keys, strings.Join(md.Get("authorization"), ","))
	return &pb.InsertResponse{Id: req.GetVector().GetId()}, nil
}

func (f *fakeCluster) BatchUpsert(ctx context.Context, req *pb.BatchUpsertRequest) (*pb.BatchUpsertResponse, error) {
	return &pb.BatchUpsertResponse{Upserted: int64(len(req.GetVectors()))}, nil
}

func TestRouteDefaultTenant(t *testing.T) {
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
	svc.RouteDefaultTenant(fake, func(id string) bool { return id == "shard-0" })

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

	// A shard tenant is served here, to a key for the default tenant.
	if _, err := svc.Insert(user, &pb.InsertRequest{Vector: vec("shard-0")}); err != nil {
		t.Fatal(err)
	}
	if _, _, err := store.Get("shard-0", 1); err != nil {
		t.Fatalf("shard tenant write not stored locally: %v", err)
	}
	if len(fake.keys) != 1 {
		t.Fatal("shard tenant write was routed")
	}

	resp, err := svc.BatchUpsert(user, &pb.BatchUpsertRequest{Vectors: []*pb.Vector{vec(""), vec("shard-0"), vec("default")}})
	if err != nil || resp.GetUpserted() != 3 {
		t.Fatalf("mixed batch: %v, %v", resp, err)
	}

	for name, call := range map[string]func() error{
		"create tenant": func() error {
			_, err := svc.CreateTenant(admin, &pb.CreateTenantRequest{TenantId: "acme"})
			return err
		},
		"delete tenant": func() error {
			_, err := svc.DeleteTenant(admin, &pb.DeleteTenantRequest{TenantId: "shard-0"})
			return err
		},
		"set quota": func() error {
			_, err := svc.SetQuota(admin, &pb.SetQuotaRequest{TenantId: "default"})
			return err
		},
	} {
		if err := call(); status.Code(err) != codes.FailedPrecondition {
			t.Errorf("%s in cluster mode: %v, want FailedPrecondition", name, err)
		}
	}
	if _, err := svc.List(user, &pb.ListRequest{}); status.Code(err) != codes.Unimplemented {
		t.Errorf("list in cluster mode: %v, want Unimplemented", err)
	}
}
