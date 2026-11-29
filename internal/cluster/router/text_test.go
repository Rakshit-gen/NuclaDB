package router

import (
	"context"
	"math/rand/v2"
	"slices"
	"strconv"
	"strings"
	"testing"

	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"

	pb "github.com/Rakshit-gen/nucladb/proto/nucladbv1"
)

// A text search across shards ranks like the same search on one store:
// the router sums each shard's BM25 counts first. With each shard's own
// counts, 1 of these 200 queries got the same top 10.
func TestTextSearchAcrossShardsMatchesOneStore(t *testing.T) {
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

	// Zipf-like words: a few common, many rare, as in real text.
	r := rand.New(rand.NewPCG(1, 2))
	zipf := rand.NewZipf(r, 1.1, 1, 499)
	word := func() string { return "w" + strconv.FormatUint(zipf.Uint64(), 10) }
	var vecs []*pb.Vector
	for i := range 1000 {
		words := make([]string, 5+r.IntN(30))
		for j := range words {
			words[j] = word()
		}
		vecs = append(vecs, &pb.Vector{Id: strconv.Itoa(i), Values: []float32{1, 1}, Text: strings.Join(words, " ")})
	}
	if _, err := svc.BatchUpsert(ctx, &pb.BatchUpsertRequest{Vectors: vecs}); err != nil {
		t.Fatal(err)
	}
	if _, err := single.BatchUpsert(ctx, &pb.BatchUpsertRequest{Vectors: vecs}); err != nil {
		t.Fatal(err)
	}
	ids := func(ms []*pb.ScoredVector) []string {
		var out []string
		for _, m := range ms {
			out = append(out, m.GetId())
		}
		return out
	}
	for range 200 {
		q := make([]string, 1+r.IntN(3))
		for j := range q {
			q[j] = word()
		}
		req := &pb.SearchRequest{TextQuery: strings.Join(q, " "), TopK: 10}
		got, err := svc.Search(ctx, req)
		if err != nil {
			t.Fatal(err)
		}
		want, err := single.Search(ctx, req)
		if err != nil {
			t.Fatal(err)
		}
		if g, w := ids(got.GetMatches()), ids(want.GetMatches()); !slices.Equal(g, w) {
			t.Fatalf("%q: across shards %v, on one store %v", req.TextQuery, g, w)
		}
	}
}
