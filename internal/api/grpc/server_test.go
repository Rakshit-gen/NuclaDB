package grpc

import (
	"context"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"math"
	"net"
	"strconv"
	"strings"
	"testing"

	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/test/bufconn"

	"github.com/Rakshit-gen/nucladb/internal/engine"
	"github.com/Rakshit-gen/nucladb/internal/index/hnsw"
	pb "github.com/Rakshit-gen/nucladb/proto/nucladbv1"
)

func startTestServer(t *testing.T) pb.NuclaDBClient {
	t.Helper()

	store, err := engine.OpenStore(t.TempDir(), hnsw.Config{Dim: 4, M: 16, EfConstruction: 100, Metric: hnsw.L2(), Seed: 1})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { store.Close() })

	lis := bufconn.Listen(1024 * 1024)
	grpcServer := grpc.NewServer()
	pb.RegisterNuclaDBServer(grpcServer, New(store))
	go func() {
		_ = grpcServer.Serve(lis)
	}()
	t.Cleanup(grpcServer.Stop)

	conn, err := grpc.NewClient("passthrough:///bufnet",
		grpc.WithContextDialer(func(ctx context.Context, _ string) (net.Conn, error) { return lis.DialContext(ctx) }),
		grpc.WithTransportCredentials(insecure.NewCredentials()))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { conn.Close() })

	return pb.NewNuclaDBClient(conn)
}

func TestGRPCInsertAndSearch(t *testing.T) {
	client := startTestServer(t)
	ctx := context.Background()

	_, err := client.Insert(ctx, &pb.InsertRequest{Vector: &pb.Vector{
		Id:       "1",
		Values:   []float32{1, 0, 0, 0},
		Metadata: map[string]string{"lang": "go"},
	}})
	if err != nil {
		t.Fatal(err)
	}
	_, err = client.Insert(ctx, &pb.InsertRequest{Vector: &pb.Vector{
		Id:     "2",
		Values: []float32{0, 1, 0, 0},
	}})
	if err != nil {
		t.Fatal(err)
	}

	resp, err := client.Search(ctx, &pb.SearchRequest{
		Query: []float32{1, 0, 0, 0},
		TopK:  1,
	})
	if err != nil {
		t.Fatal(err)
	}
	if len(resp.Matches) != 1 || resp.Matches[0].Id != "1" || resp.Matches[0].Metadata["lang"] != "go" {
		t.Fatalf("unexpected search response: %+v", resp)
	}
}

func TestGRPCDelete(t *testing.T) {
	client := startTestServer(t)
	ctx := context.Background()

	_, err := client.Insert(ctx, &pb.InsertRequest{Vector: &pb.Vector{Id: "1", Values: []float32{1, 0, 0, 0}}})
	if err != nil {
		t.Fatal(err)
	}
	if _, err := client.Delete(ctx, &pb.DeleteRequest{Id: "1"}); err != nil {
		t.Fatal(err)
	}

	resp, err := client.Search(ctx, &pb.SearchRequest{Query: []float32{1, 0, 0, 0}, TopK: 5})
	if err != nil {
		t.Fatal(err)
	}
	for _, m := range resp.Matches {
		if m.Id == "1" {
			t.Fatalf("deleted id=1 still returned: %+v", resp.Matches)
		}
	}
}

func TestGRPCBatchUpsert(t *testing.T) {
	client := startTestServer(t)
	ctx := context.Background()

	resp, err := client.BatchUpsert(ctx, &pb.BatchUpsertRequest{Vectors: []*pb.Vector{
		{Id: "1", Values: []float32{1, 0, 0, 0}},
		{Id: "2", Values: []float32{0, 1, 0, 0}},
		{Id: "3", Values: []float32{0, 0, 1, 0}},
	}})
	if err != nil {
		t.Fatal(err)
	}
	if resp.Upserted != 3 {
		t.Fatalf("Upserted = %d, want 3", resp.Upserted)
	}
}

func TestGRPCRejectsMismatchedMetric(t *testing.T) {
	client := startTestServer(t)
	ctx := context.Background()

	_, err := client.Search(ctx, &pb.SearchRequest{
		Query:  []float32{1, 0, 0, 0},
		TopK:   1,
		Metric: pb.DistanceMetric_DISTANCE_METRIC_COSINE,
	})
	if err == nil {
		t.Fatal("expected an error for a metric mismatch, got nil")
	}
}

func TestGRPCStringIDs(t *testing.T) {
	client := startTestServer(t)
	ctx := context.Background()
	uuid := "3f2b8c1e-9a4d-4e7f-b1c2-5d6e7f8a9b0c"
	for _, id := range []string{uuid, "doc-7#chunk3", "42"} {
		if _, err := client.Insert(ctx, &pb.InsertRequest{Vector: &pb.Vector{Id: id, Values: []float32{1, 0, 0, 0}, Metadata: map[string]string{"k": id}}}); err != nil {
			t.Fatalf("insert %q: %v", id, err)
		}
	}
	got, err := client.Get(ctx, &pb.GetRequest{Id: uuid})
	if err != nil || got.GetVector().GetId() != uuid || len(got.GetVector().GetMetadata()) != 1 || got.GetVector().GetMetadata()["k"] != uuid {
		t.Fatalf("get %q: %v %v", uuid, got, err)
	}
	res, err := client.Search(ctx, &pb.SearchRequest{Query: []float32{1, 0, 0, 0}, TopK: 10})
	if err != nil {
		t.Fatal(err)
	}
	seen := map[string]bool{}
	for _, m := range res.GetMatches() {
		seen[m.GetId()] = true
		if _, leaked := m.GetMetadata()[engine.IDKey]; leaked {
			t.Fatalf("search result %s shows the internal id key", m.GetId())
		}
	}
	if !seen[uuid] || !seen["doc-7#chunk3"] || !seen["42"] {
		t.Fatalf("search ids = %v", seen)
	}
	list, err := client.List(ctx, &pb.ListRequest{})
	if err != nil || len(list.GetIds()) != 3 {
		t.Fatalf("list = %v, %v", list.GetIds(), err)
	}
	for _, id := range list.GetIds() {
		if !seen[id] {
			t.Fatalf("list returned %q, not an id that was stored", id)
		}
	}
	if _, err := client.UpdateMetadata(ctx, &pb.UpdateMetadataRequest{Id: uuid, Metadata: map[string]string{"k": "new"}}); err != nil {
		t.Fatal(err)
	}
	if got, _ := client.Get(ctx, &pb.GetRequest{Id: uuid}); got.GetVector().GetMetadata()["k"] != "new" {
		t.Fatalf("after update: %v", got)
	}
	if del, err := client.Delete(ctx, &pb.DeleteRequest{Id: uuid}); err != nil || !del.GetDeleted() {
		t.Fatalf("delete: %v %v", del, err)
	}
	if _, err := client.Get(ctx, &pb.GetRequest{Id: uuid}); status.Code(err) != codes.NotFound {
		t.Fatalf("get after delete: %v", err)
	}
	for _, bad := range []string{"", strings.Repeat("x", engine.MaxIDLength+1)} {
		if _, err := client.Insert(ctx, &pb.InsertRequest{Vector: &pb.Vector{Id: bad, Values: []float32{1, 0, 0, 0}}}); status.Code(err) != codes.InvalidArgument {
			t.Fatalf("id of %d bytes: %v", len(bad), err)
		}
	}
	if _, err := client.Insert(ctx, &pb.InsertRequest{Vector: &pb.Vector{Id: "1", Values: []float32{1, 0, 0, 0}, Metadata: map[string]string{engine.IDKey: "spoof"}}}); status.Code(err) != codes.InvalidArgument {
		t.Fatalf("reserved metadata key: %v", err)
	}
}

// A string id whose hash lands on a stored numeric id must not replace,
// read or delete it.
func TestGRPCIDCollisionIsRefused(t *testing.T) {
	client := startTestServer(t)
	ctx := context.Background()
	const s = "collider"
	n, _, _ := engine.ParseID(s)
	num := strconv.FormatUint(n, 10) // the numeric id with the same slot
	if _, err := client.Insert(ctx, &pb.InsertRequest{Vector: &pb.Vector{Id: num, Values: []float32{1, 0, 0, 0}}}); err != nil {
		t.Fatal(err)
	}
	if _, err := client.Insert(ctx, &pb.InsertRequest{Vector: &pb.Vector{Id: s, Values: []float32{0, 1, 0, 0}}}); status.Code(err) != codes.AlreadyExists {
		t.Fatalf("colliding insert: %v, want AlreadyExists", err)
	}
	if _, err := client.Get(ctx, &pb.GetRequest{Id: s}); status.Code(err) != codes.NotFound {
		t.Fatalf("colliding get: %v, want NotFound", err)
	}
	if _, err := client.UpdateMetadata(ctx, &pb.UpdateMetadataRequest{Id: s, Metadata: map[string]string{"a": "b"}}); status.Code(err) != codes.NotFound {
		t.Fatalf("colliding update: %v, want NotFound", err)
	}
	if del, err := client.Delete(ctx, &pb.DeleteRequest{Id: s}); err != nil || del.GetDeleted() {
		t.Fatalf("colliding delete: %v %v", del, err)
	}
	if got, err := client.Get(ctx, &pb.GetRequest{Id: num}); err != nil || got.GetVector().GetValues()[0] != 1 {
		t.Fatalf("the numeric id was disturbed: %v %v", got, err)
	}
}

func TestGRPCSearchMaxScore(t *testing.T) {
	client := startTestServer(t)
	ctx := context.Background()
	for id, v := range map[string][]float32{"near": {1, 0, 0, 0}, "far": {0, 1, 0, 0}} {
		if _, err := client.Insert(ctx, &pb.InsertRequest{Vector: &pb.Vector{Id: id, Values: v}}); err != nil {
			t.Fatal(err)
		}
	}
	search := func(max *float32) ([]*pb.ScoredVector, error) {
		resp, err := client.Search(ctx, &pb.SearchRequest{Query: []float32{1, 0, 0, 0}, TopK: 10, MaxScore: max})
		return resp.GetMatches(), err
	}
	f := func(v float32) *float32 { return &v }

	if m, err := search(nil); err != nil || len(m) != 2 {
		t.Fatalf("no threshold: %v, %v", m, err)
	}
	if m, err := search(f(0.5)); err != nil || len(m) != 1 || m[0].GetId() != "near" {
		t.Fatalf("max 0.5: %v, %v", m, err)
	}
	if m, err := search(f(-1)); err != nil || len(m) != 0 {
		t.Fatalf("max -1: %v, %v", m, err)
	}
	// A match scored exactly at the threshold stays.
	if m, err := search(f(0)); err != nil || len(m) != 1 {
		t.Fatalf("max 0: %v, %v", m, err)
	}
	nan := float32(math.NaN())
	if _, err := search(&nan); status.Code(err) != codes.InvalidArgument {
		t.Fatalf("NaN max_score: %v, want InvalidArgument", err)
	}
}
