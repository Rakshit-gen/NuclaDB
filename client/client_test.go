package client_test

import (
	"context"
	"crypto/rand"
	"encoding/hex"
	"errors"
	"net"
	"path/filepath"
	"reflect"
	"slices"
	"testing"

	"google.golang.org/grpc"

	"github.com/Rakshit-gen/nucladb/client"
	grpcapi "github.com/Rakshit-gen/nucladb/internal/api/grpc"
	"github.com/Rakshit-gen/nucladb/internal/auth"
	"github.com/Rakshit-gen/nucladb/internal/engine"
	"github.com/Rakshit-gen/nucladb/internal/index/hnsw"
	pb "github.com/Rakshit-gen/nucladb/proto/nucladbv1"
)

// serve runs a real server on a local port; with adminKey set it requires
// API keys.
func serve(t *testing.T, adminKey string) string {
	t.Helper()
	dir := t.TempDir()
	store, err := engine.OpenStore(dir, hnsw.Config{Dim: 2, M: 16, EfConstruction: 100, Metric: hnsw.L2(), Seed: 1})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { store.Close() })
	svc := grpcapi.New(store)
	opts := []grpc.ServerOption{grpc.UnaryInterceptor(auth.UnaryServerInterceptor())}
	if adminKey != "" {
		keys, err := auth.New([]auth.Key{{Key: adminKey, Tenants: []string{"*"}, Admin: true}})
		if err != nil {
			t.Fatal(err)
		}
		if err := keys.IssuedFrom(filepath.Join(dir, "api_keys.json")); err != nil {
			t.Fatal(err)
		}
		svc.RequireKeys(keys)
		opts = append(opts, grpc.InTapHandle(auth.TapHandle(keys)))
	}
	lis, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	s := grpc.NewServer(opts...)
	pb.RegisterNuclaDBServer(s, svc)
	go func() { _ = s.Serve(lis) }()
	t.Cleanup(s.Stop)
	return lis.Addr().String()
}

func dial(t *testing.T, addr string, opts ...client.Option) *client.Client {
	t.Helper()
	c, err := client.New(addr, opts...)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { c.Close() })
	return c
}

func ids(ms []client.Match) []string {
	out := make([]string, len(ms))
	for i, m := range ms {
		out[i] = m.ID
	}
	return out
}

func check(t *testing.T, what string, got, want any) {
	t.Helper()
	if !reflect.DeepEqual(got, want) {
		t.Fatalf("%s: got %v, want %v", what, got, want)
	}
}

func TestClient(t *testing.T) {
	ctx := context.Background()
	addr := serve(t, "")
	db := dial(t, addr, client.WithTenant("go"), client.WithBatchSize(1))
	if err := db.CreateTenant(ctx, "go", client.TenantOptions{Dim: 2, Metric: "cosine"}); err != nil {
		t.Fatal(err)
	}

	if err := db.Insert(ctx, client.Vector{ID: "a", Values: []float32{1, 0}, Metadata: client.Metadata{"year": 2024, "tags": []string{"db", "go"}, "ok": true}}); err != nil {
		t.Fatal(err)
	}
	n, err := db.Upsert(ctx, []client.Vector{
		{ID: "b", Values: []float32{0, 1}, Metadata: client.Metadata{"year": 2020}, Text: "raft leader election", Sparse: &client.Sparse{Indices: []uint32{3}, Values: []float32{2}}},
		{ID: "c", Values: []float32{0.7, 0.7}, Named: map[string][]float32{"title": {1, 0, 0}}},
	})
	if err != nil || n != 2 {
		t.Fatalf("upsert: %d, %v", n, err)
	}
	count, _ := db.Count(ctx)
	check(t, "count", count, int64(3))

	search := func(q []float32, o client.SearchOptions) []client.Match {
		t.Helper()
		ms, err := db.Search(ctx, q, o)
		if err != nil {
			t.Fatal(err)
		}
		return ms
	}
	top := search([]float32{1, 0}, client.SearchOptions{TopK: 2, WithVectors: true})
	check(t, "nearest", ids(top), []string{"a", "c"})
	check(t, "values", top[0].Values, []float32{1, 0})
	check(t, "metadata", top[0].Metadata, client.Metadata{"year": 2024.0, "tags": []string{"db", "go"}, "ok": true})

	check(t, "gte", ids(search([]float32{0, 1}, client.SearchOptions{Filters: []client.Filter{client.Gte("year", 2023)}})), []string{"a"})
	check(t, "eq on list", ids(search([]float32{0, 1}, client.SearchOptions{Filters: []client.Filter{client.Eq("tags", "go")}})), []string{"a"})
	check(t, "eq bool", ids(search([]float32{0, 1}, client.SearchOptions{Filters: []client.Filter{client.Eq("ok", true)}})), []string{"a"})
	check(t, "in numbers", ids(search([]float32{0, 1}, client.SearchOptions{Filters: []client.Filter{client.In("year", 2020, 1999)}})), []string{"b"})
	check(t, "exists", ids(search([]float32{1, 0}, client.SearchOptions{Filters: []client.Filter{client.Exists("year")}})), []string{"a", "b"})
	check(t, "text", ids(search(nil, client.SearchOptions{TextQuery: "election"})), []string{"b"})
	check(t, "sparse", ids(search(nil, client.SearchOptions{SparseQuery: &client.Sparse{Indices: []uint32{3}, Values: []float32{1}}})), []string{"b"})
	check(t, "named", ids(search([]float32{0, 0, 1}, client.SearchOptions{VectorName: "title"})), []string{"c"})
	if got := search([]float32{1, 0}, client.SearchOptions{TextQuery: "raft", TopK: 3}); len(got) != 3 {
		t.Fatalf("hybrid: %v", ids(got))
	}

	groups, err := db.SearchGroups(ctx, []float32{1, 0}, "year", 2, client.SearchOptions{})
	if err != nil {
		t.Fatal(err)
	}
	check(t, "groups", []string{groups[0].Key, groups[1].Key}, []string{"2024", "2020"})
	batch, err := db.SearchBatch(ctx, []client.BatchSearch{{Query: []float32{1, 0}, SearchOptions: client.SearchOptions{TopK: 1}}, {Query: []float32{0, 1}, SearchOptions: client.SearchOptions{TopK: 1}}})
	if err != nil {
		t.Fatal(err)
	}
	check(t, "batch", []string{batch[0][0].ID, batch[1][0].ID}, []string{"a", "b"})

	b, err := db.Get(ctx, "b")
	if err != nil {
		t.Fatal(err)
	}
	check(t, "text", b.Text, "raft leader election")
	check(t, "sparse", b.Sparse, &client.Sparse{Indices: []uint32{3}, Values: []float32{2}})
	c, _ := db.Get(ctx, "c")
	check(t, "named", c.Named, map[string][]float32{"title": {1, 0, 0}})
	if v, err := db.Get(ctx, "missing"); v != nil || err != nil {
		t.Fatalf("missing id: %v, %v", v, err)
	}
	many, _ := db.GetMany(ctx, []string{"a", "missing"})
	check(t, "get many", len(many), 1)

	if err := db.UpdateMetadata(ctx, "b", client.Metadata{"year": 2025}); err != nil {
		t.Fatal(err)
	}
	b, _ = db.Get(ctx, "b")
	check(t, "updated", b.Metadata, client.Metadata{"year": 2025.0})
	check(t, "text kept", b.Text, "raft leader election")

	var all []string
	for id, err := range db.List(ctx) {
		if err != nil {
			t.Fatal(err)
		}
		all = append(all, id)
	}
	slices.Sort(all)
	check(t, "list", all, []string{"a", "b", "c"})
	var recent []string
	for id, err := range db.List(ctx, client.Gt("year", 2024)) {
		if err != nil {
			t.Fatal(err)
		}
		recent = append(recent, id)
	}
	check(t, "filtered list", recent, []string{"b"})

	deleted, _ := db.DeleteWhere(ctx, client.Eq("year", 2025))
	check(t, "delete where", deleted, int64(1))
	ok, _ := db.Delete(ctx, "a")
	again, _ := db.Delete(ctx, "a")
	check(t, "delete", []bool{ok, again}, []bool{true, false})

	tenants, _ := db.ListTenants(ctx)
	i := slices.IndexFunc(tenants, func(t client.Tenant) bool { return t.ID == "go" })
	check(t, "tenant", []any{tenants[i].Dim, tenants[i].Metric}, []any{2, "cosine"})
	if err := db.SetQuota(ctx, "go", 1, 0); err != nil {
		t.Fatal(err)
	}
	err = db.Insert(ctx, client.Vector{ID: "d", Values: []float32{1, 1}})
	if !errors.Is(err, client.ErrQuotaExceeded) || !errors.Is(err, client.ErrFailedPrecondition) {
		t.Fatalf("full tenant: %v", err)
	}
	if _, err := db.Search(ctx, []float32{1, 2, 3}, client.SearchOptions{}); !errors.Is(err, client.ErrInvalidArgument) || errors.Is(err, client.ErrNotFound) {
		t.Fatalf("wrong size: %v", err)
	}
	if _, err := dial(t, addr, client.WithTenant("nope")).Get(ctx, "x"); !errors.Is(err, client.ErrNotFound) {
		t.Fatalf("missing tenant: %v", err)
	}
	if err := db.Insert(ctx, client.Vector{ID: "e", Values: []float32{1, 1}, Metadata: client.Metadata{"x": 1i}}); !errors.Is(err, client.ErrInvalidArgument) {
		t.Fatalf("bad metadata type: %v", err)
	}
	if err := db.DeleteTenant(ctx, "go"); err != nil {
		t.Fatal(err)
	}
}

func TestAPIKeys(t *testing.T) {
	ctx := context.Background()
	b := make([]byte, 16)
	rand.Read(b)
	admin := hex.EncodeToString(b) // made per run, not a real key
	addr := serve(t, admin)

	if _, err := dial(t, addr).Count(ctx); !errors.Is(err, client.ErrUnauthenticated) {
		t.Fatalf("no key: %v", err)
	}
	db := dial(t, addr, client.WithAPIKey(admin))
	for _, id := range []string{"a", "b"} {
		if err := db.CreateTenant(ctx, id, client.TenantOptions{Dim: 2}); err != nil {
			t.Fatal(err)
		}
	}
	key, info, err := db.CreateKey(ctx, "app", []string{"a"}, false, 0)
	if err != nil {
		t.Fatal(err)
	}
	keys, _ := db.ListKeys(ctx)
	if !slices.ContainsFunc(keys, func(k client.APIKey) bool { return k.ID == info.ID }) {
		t.Fatalf("key %s not listed", info.ID)
	}
	scoped := dial(t, addr, client.WithAPIKey(key), client.WithTenant("a"))
	if err := scoped.Insert(ctx, client.Vector{ID: "1", Values: []float32{1, 0}}); err != nil {
		t.Fatal(err)
	}
	if _, err := dial(t, addr, client.WithAPIKey(key), client.WithTenant("b")).Count(ctx); !errors.Is(err, client.ErrPermissionDenied) {
		t.Fatalf("other tenant: %v", err)
	}
	if err := db.RevokeKey(ctx, info.ID); err != nil {
		t.Fatal(err)
	}
	if _, err := scoped.Count(ctx); !errors.Is(err, client.ErrUnauthenticated) {
		t.Fatalf("revoked key: %v", err)
	}

	if _, err := client.New("example.com:9090", client.WithAPIKey("k")); err == nil {
		t.Fatal("sent an API key over plaintext to a remote host")
	}
	if _, err := client.New("example.com:9090", client.WithAPIKey("k"), client.WithInsecureAPIKey()); err != nil {
		t.Fatal(err)
	}
}
