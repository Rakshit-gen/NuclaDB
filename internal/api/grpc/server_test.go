package grpc

import (
	"context"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"math"
	"net"
	"slices"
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

func TestGRPCSearchWithVectorsAndBatches(t *testing.T) {
	client := startTestServer(t)
	ctx := context.Background()
	vecs := map[string][]float32{"1": {1, 0, 0, 0}, "doc-a": {0, 1, 0, 0}, "3": {0, 0, 1, 0}}
	for id, v := range vecs {
		if _, err := client.Insert(ctx, &pb.InsertRequest{Vector: &pb.Vector{Id: id, Values: v, Metadata: map[string]string{"k": id}}}); err != nil {
			t.Fatal(err)
		}
	}

	// with_vectors returns each match's vector; without it, none.
	resp, err := client.Search(ctx, &pb.SearchRequest{Query: []float32{0, 1, 0, 0}, TopK: 2, WithVectors: true})
	if err != nil || len(resp.GetMatches()) != 2 {
		t.Fatalf("with_vectors: %v, %v", resp, err)
	}
	for _, m := range resp.GetMatches() {
		if !slices.Equal(m.GetValues(), vecs[m.GetId()]) {
			t.Fatalf("match %s values %v, want %v", m.GetId(), m.GetValues(), vecs[m.GetId()])
		}
	}
	resp, _ = client.Search(ctx, &pb.SearchRequest{Query: []float32{0, 1, 0, 0}, TopK: 2})
	if len(resp.GetMatches()[0].GetValues()) != 0 {
		t.Fatal("values returned without with_vectors")
	}

	// SearchBatch answers each search in order.
	batch, err := client.SearchBatch(ctx, &pb.SearchBatchRequest{Searches: []*pb.SearchRequest{
		{Query: []float32{1, 0, 0, 0}, TopK: 1},
		{Query: []float32{0, 0, 1, 0}, TopK: 1, WithVectors: true},
		{Query: []float32{0, 1, 0, 0}, TopK: 3, MaxScore: new(float32)},
	}})
	if err != nil || len(batch.GetResults()) != 3 {
		t.Fatalf("batch: %v, %v", batch, err)
	}
	if got := batch.GetResults()[0].GetMatches()[0].GetId(); got != "1" {
		t.Fatalf("search 0 found %s", got)
	}
	if m := batch.GetResults()[1].GetMatches()[0]; m.GetId() != "3" || len(m.GetValues()) != 4 {
		t.Fatalf("search 1 found %v", m)
	}
	if m := batch.GetResults()[2].GetMatches(); len(m) != 1 || m[0].GetId() != "doc-a" {
		t.Fatalf("search 2 found %v", m)
	}
	// One bad search fails the call and says which.
	_, err = client.SearchBatch(ctx, &pb.SearchBatchRequest{Searches: []*pb.SearchRequest{
		{Query: []float32{1, 0, 0, 0}, TopK: 1},
		{Query: []float32{1, 0}, TopK: 1},
	}})
	if status.Code(err) != codes.InvalidArgument || !strings.Contains(err.Error(), "search 1") {
		t.Fatalf("bad search in batch: %v", err)
	}
	if _, err = client.SearchBatch(ctx, &pb.SearchBatchRequest{Searches: make([]*pb.SearchRequest, MaxSearchBatch+1)}); status.Code(err) != codes.InvalidArgument {
		t.Fatalf("oversized batch: %v", err)
	}
	if b, err := client.SearchBatch(ctx, &pb.SearchBatchRequest{}); err != nil || len(b.GetResults()) != 0 {
		t.Fatalf("empty batch: %v, %v", b, err)
	}

	// GetBatch keeps request order and lists what's missing.
	got, err := client.GetBatch(ctx, &pb.GetBatchRequest{Ids: []string{"3", "nope", "doc-a", "99"}})
	if err != nil {
		t.Fatal(err)
	}
	if len(got.GetVectors()) != 2 || got.GetVectors()[0].GetId() != "3" || got.GetVectors()[1].GetId() != "doc-a" ||
		!slices.Equal(got.GetVectors()[1].GetValues(), vecs["doc-a"]) || got.GetVectors()[1].GetMetadata()["k"] != "doc-a" {
		t.Fatalf("vectors: %v", got.GetVectors())
	}
	if !slices.Equal(got.GetMissing(), []string{"nope", "99"}) {
		t.Fatalf("missing: %v", got.GetMissing())
	}
	if _, err := client.GetBatch(ctx, &pb.GetBatchRequest{Ids: []string{""}}); status.Code(err) != codes.InvalidArgument {
		t.Fatalf("empty id: %v", err)
	}
	if _, err := client.GetBatch(ctx, &pb.GetBatchRequest{Ids: make([]string, MaxGetBatch+1)}); status.Code(err) != codes.InvalidArgument {
		t.Fatalf("oversized get batch: %v", err)
	}
}

func TestGRPCGetBatchCountsEachID(t *testing.T) {
	client := startTestServer(t)
	ctx := context.Background()
	if _, err := client.CreateTenant(ctx, &pb.CreateTenantRequest{TenantId: "slow", Quota: &pb.TenantQuota{MaxQps: 3}}); err != nil {
		t.Fatal(err)
	}
	ids := []string{"1", "2", "3", "4", "5"}
	if _, err := client.GetBatch(ctx, &pb.GetBatchRequest{TenantId: "slow", Ids: ids}); err == nil {
		t.Fatal("a 5-id batch passed a 3/s limit")
	}
	if _, err := client.GetBatch(ctx, &pb.GetBatchRequest{TenantId: "slow", Ids: ids[:3]}); err != nil {
		t.Fatalf("a 3-id batch under a 3/s limit: %v", err)
	}
}

func TestGRPCListAndDeleteByFilter(t *testing.T) {
	client := startTestServer(t)
	ctx := context.Background()
	for i, id := range []string{"doc-a", "doc-b", "7", "8"} {
		team := "ads"
		if i%2 == 0 {
			team = "search"
		}
		v := []float32{float32(i + 1), 0, 0, 0}
		if _, err := client.Insert(ctx, &pb.InsertRequest{Vector: &pb.Vector{Id: id, Values: v, Metadata: map[string]string{"team": team}}}); err != nil {
			t.Fatal(err)
		}
	}
	search := []*pb.MetadataFilter{{Key: "team", Value: "search"}}
	resp, err := client.List(ctx, &pb.ListRequest{Filters: search})
	if err != nil {
		t.Fatal(err)
	}
	got := slices.Sorted(slices.Values(resp.GetIds()))
	if !slices.Equal(got, []string{"7", "doc-a"}) {
		t.Fatalf("list team=search: %v", resp.GetIds())
	}

	if _, err := client.DeleteByFilter(ctx, &pb.DeleteByFilterRequest{}); status.Code(err) != codes.InvalidArgument {
		t.Fatalf("delete with no filter: %v, want InvalidArgument", err)
	}
	bad := []*pb.MetadataFilter{{Key: "team", Op: pb.FilterOp_FILTER_OP_GT, Value: "x"}}
	if _, err := client.DeleteByFilter(ctx, &pb.DeleteByFilterRequest{Filters: bad}); status.Code(err) != codes.InvalidArgument {
		t.Fatalf("delete with bad filter: %v, want InvalidArgument", err)
	}
	del, err := client.DeleteByFilter(ctx, &pb.DeleteByFilterRequest{Filters: search})
	if err != nil || del.GetDeleted() != 2 {
		t.Fatalf("delete team=search: %v, %v", del, err)
	}
	cnt, err := client.Count(ctx, &pb.CountRequest{})
	if err != nil || cnt.GetCount() != 2 {
		t.Fatalf("count after delete: %v, %v", cnt, err)
	}
	if _, err := client.Get(ctx, &pb.GetRequest{Id: "doc-a"}); status.Code(err) != codes.NotFound {
		t.Fatalf("doc-a after delete: %v, want NotFound", err)
	}
}

func TestGRPCTextSparseAndHybridSearch(t *testing.T) {
	client := startTestServer(t)
	ctx := context.Background()
	docs := []*pb.Vector{
		{Id: "raft", Values: []float32{1, 0, 0, 0}, Text: "raft consensus and leader election", Sparse: &pb.SparseVector{Indices: []uint32{1}, Values: []float32{2}}},
		{Id: "hnsw", Values: []float32{0, 1, 0, 0}, Text: "hnsw graph search", Sparse: &pb.SparseVector{Indices: []uint32{2}, Values: []float32{1}}},
		{Id: "pasta", Values: []float32{0, 0, 1, 0}, Text: "cooking pasta", Metadata: map[string]string{"kind": "food"}},
	}
	if _, err := client.BatchUpsert(ctx, &pb.BatchUpsertRequest{Vectors: docs}); err != nil {
		t.Fatal(err)
	}
	ids := func(r *pb.SearchResponse) (out []string) {
		for _, m := range r.GetMatches() {
			out = append(out, m.GetId())
		}
		return out
	}

	r, err := client.Search(ctx, &pb.SearchRequest{TextQuery: "Leader election", TopK: 5})
	if err != nil || !slices.Equal(ids(r), []string{"raft"}) || r.GetMatches()[0].GetScore() >= 0 {
		t.Fatalf("text search: %v, %v", r, err)
	}
	if len(r.GetMatches()[0].GetMetadata()) != 0 {
		t.Fatalf("reserved keys leaked into metadata: %v", r.GetMatches()[0].GetMetadata())
	}
	r, err = client.Search(ctx, &pb.SearchRequest{SparseQuery: &pb.SparseVector{Indices: []uint32{1, 2}, Values: []float32{1, 1}}, TopK: 5})
	if err != nil || !slices.Equal(ids(r), []string{"raft", "hnsw"}) {
		t.Fatalf("sparse search: %v, %v", r, err)
	}
	// Hybrid: the dense query favours hnsw, the text query raft. Both rank
	// in both lists, so fusion puts the two above pasta.
	r, err = client.Search(ctx, &pb.SearchRequest{Query: []float32{0, 1, 0, 0}, TextQuery: "raft hnsw", TopK: 3})
	if err != nil || len(r.GetMatches()) != 3 || r.GetMatches()[2].GetId() != "pasta" {
		t.Fatalf("hybrid search: %v, %v", r, err)
	}
	r, err = client.Search(ctx, &pb.SearchRequest{TextQuery: "pasta raft", TopK: 5, Filters: []*pb.MetadataFilter{{Key: "kind", Value: "food"}}})
	if err != nil || !slices.Equal(ids(r), []string{"pasta"}) {
		t.Fatalf("filtered text search: %v, %v", r, err)
	}

	if _, err := client.Search(ctx, &pb.SearchRequest{TopK: 5}); status.Code(err) != codes.InvalidArgument {
		t.Fatalf("empty search: %v, want InvalidArgument", err)
	}
	bad := &pb.Vector{Id: "x", Values: []float32{1, 1, 0, 0}, Sparse: &pb.SparseVector{Indices: []uint32{1, 1}, Values: []float32{1, 1}}}
	if _, err := client.Insert(ctx, &pb.InsertRequest{Vector: bad}); status.Code(err) != codes.InvalidArgument {
		t.Fatalf("duplicate sparse index: %v, want InvalidArgument", err)
	}

	// Get returns text and sparse; replacing metadata keeps them.
	if _, err := client.UpdateMetadata(ctx, &pb.UpdateMetadataRequest{Id: "raft", Metadata: map[string]string{"kind": "db"}}); err != nil {
		t.Fatal(err)
	}
	g, err := client.Get(ctx, &pb.GetRequest{Id: "raft"})
	if err != nil || g.GetVector().GetText() != "raft consensus and leader election" ||
		!slices.Equal(g.GetVector().GetSparse().GetIndices(), []uint32{1}) || len(g.GetVector().GetMetadata()) != 1 {
		t.Fatalf("get after metadata update: %v, %v", g, err)
	}
}

func TestGRPCGroupBy(t *testing.T) {
	client := startTestServer(t)
	ctx := context.Background()
	docs := []*pb.Vector{
		{Id: "a1", Values: []float32{1, 0, 0, 0}, Metadata: map[string]string{"doc": "a"}},
		{Id: "a2", Values: []float32{0.9, 0.1, 0, 0}, Metadata: map[string]string{"doc": "a"}},
		{Id: "a3", Values: []float32{0.8, 0.2, 0, 0}, Metadata: map[string]string{"doc": "a"}},
		{Id: "b1", Values: []float32{0.7, 0.3, 0, 0}, Metadata: map[string]string{"doc": "b"}},
		{Id: "c1", Values: []float32{0, 0, 1, 0}, Metadata: map[string]string{"doc": "c"}},
		{Id: "none", Values: []float32{1, 0, 0, 0}},
	}
	if _, err := client.BatchUpsert(ctx, &pb.BatchUpsertRequest{Vectors: docs}); err != nil {
		t.Fatal(err)
	}
	shape := func(r *pb.SearchResponse) (out []string) {
		for _, g := range r.GetGroups() {
			s := g.GetKey() + ":"
			for _, m := range g.GetMatches() {
				s += m.GetId() + ","
			}
			out = append(out, s)
		}
		return out
	}
	q := []float32{1, 0, 0, 0}
	r, err := client.Search(ctx, &pb.SearchRequest{Query: q, TopK: 2, GroupBy: "doc", GroupSize: 2})
	if err != nil || !slices.Equal(shape(r), []string{"a:a1,a2,", "b:b1,"}) || len(r.GetMatches()) != 0 {
		t.Fatalf("group_by: %v, %v", shape(r), err)
	}
	r, err = client.Search(ctx, &pb.SearchRequest{Query: q, TopK: 10, GroupBy: "doc"})
	if err != nil || !slices.Equal(shape(r), []string{"a:a1,", "b:b1,", "c:c1,"}) {
		t.Fatalf("default group_size: %v, %v", shape(r), err)
	}

	// A list value puts the match in each item's group.
	tags := map[string]string{"tags": engine.EncodeList([]string{"x", "y"})}
	if _, err := client.Insert(ctx, &pb.InsertRequest{Vector: &pb.Vector{Id: "t", Values: q, Metadata: tags}}); err != nil {
		t.Fatal(err)
	}
	r, err = client.Search(ctx, &pb.SearchRequest{Query: q, TopK: 5, GroupBy: "tags"})
	if err != nil || !slices.Equal(shape(r), []string{"x:t,", "y:t,"}) {
		t.Fatalf("group by list: %v, %v", shape(r), err)
	}
	if _, err := client.Search(ctx, &pb.SearchRequest{Query: q, TopK: 5, GroupBy: "doc", GroupSize: 101}); status.Code(err) != codes.InvalidArgument {
		t.Fatalf("group_size 101: %v, want InvalidArgument", err)
	}
}

func TestGRPCNamedVectors(t *testing.T) {
	client := startTestServer(t)
	ctx := context.Background()
	named := func(v ...float32) map[string]*pb.DenseVector {
		return map[string]*pb.DenseVector{"title": {Values: v}}
	}
	meta := map[string]string{"k": "v"}
	docs := []*pb.Vector{
		{Id: "1", Values: []float32{1, 0, 0, 0}, NamedVectors: named(1, 0), Metadata: meta},
		{Id: "2", Values: []float32{0, 1, 0, 0}, NamedVectors: named(0, 1)},
		{Id: "3", Values: []float32{0, 0, 1, 0}},
	}
	if _, err := client.BatchUpsert(ctx, &pb.BatchUpsertRequest{Vectors: docs}); err != nil {
		t.Fatal(err)
	}
	if len(meta) != 1 {
		t.Fatalf("the request's metadata map was changed: %v", meta)
	}
	r, err := client.Search(ctx, &pb.SearchRequest{Query: []float32{0, 1}, VectorName: "title", TopK: 5, WithVectors: true})
	if err != nil || len(r.GetMatches()) != 2 || r.GetMatches()[0].GetId() != "2" ||
		!slices.Equal(r.GetMatches()[0].GetValues(), []float32{0, 1}) || len(r.GetMatches()[0].GetMetadata()) != 0 {
		t.Fatalf("named search: %v, %v", r, err)
	}
	g, err := client.Get(ctx, &pb.GetRequest{Id: "1"})
	if err != nil || !slices.Equal(g.GetVector().GetNamedVectors()["title"].GetValues(), []float32{1, 0}) ||
		len(g.GetVector().GetMetadata()) != 1 {
		t.Fatalf("get: %v, %v", g, err)
	}
	for name, req := range map[string]*pb.SearchRequest{
		"unknown name": {Query: []float32{0, 1}, VectorName: "nope", TopK: 5},
		"wrong size":   {Query: []float32{0, 1, 0}, VectorName: "title", TopK: 5},
	} {
		if _, err := client.Search(ctx, req); status.Code(err) != codes.InvalidArgument {
			t.Fatalf("%s: %v, want InvalidArgument", name, err)
		}
	}
	bad := &pb.Vector{Id: "4", Values: []float32{1, 1, 0, 0}, NamedVectors: named(1, 2, 3)}
	if _, err := client.Insert(ctx, &pb.InsertRequest{Vector: bad}); status.Code(err) != codes.InvalidArgument {
		t.Fatalf("wrong-size named vector: %v, want InvalidArgument", err)
	}
	bad.NamedVectors = map[string]*pb.DenseVector{"has space": {Values: []float32{1, 0}}}
	if _, err := client.Insert(ctx, &pb.InsertRequest{Vector: bad}); status.Code(err) != codes.InvalidArgument {
		t.Fatalf("bad name: %v, want InvalidArgument", err)
	}
}
