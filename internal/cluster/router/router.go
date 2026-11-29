// Package router implements scatter-gather query routing over a sharded
// NuclaDB cluster: Insert and Delete go to the single shard a vector id
// hashes to, Search fans out to every shard concurrently and merges each
// shard's own top-K into one globally-ranked top-K.
package router

import (
	"context"
	"encoding/binary"
	"errors"
	"fmt"
	"hash/fnv"
	"sort"
	"strconv"
	"strings"
	"sync"

	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/protobuf/proto"

	"github.com/Rakshit-gen/nucladb/internal/engine"
	pb "github.com/Rakshit-gen/nucladb/proto/nucladbv1"
)

// ShardResolver resolves which node currently owns a shard. Satisfied by
// *internal/cluster.Cluster in production; Router only ever needs this
// narrow view of it (hashing ids to shards, then scattering/gathering
// across whichever shards exist doesn't care how ownership was decided),
// which keeps this package testable against a trivial fake instead of a
// full Raft cluster.
type ShardResolver interface {
	NumShards() int
	ShardOwner(shardID int) (nodeID, addr string, err error)
}

// ShardFor deterministically maps a vector id to one of numShards fixed
// shards via FNV-1a — fast, and good enough distribution for a
// non-adversarial id space. This is a different hash from
// internal/cluster/ring's SHA-256-based one deliberately: the ring hashes
// a changing set of *nodes* onto a hash circle so shard *ownership* moves
// minimally as nodes join/leave; here the shard *count* itself is fixed
// for the cluster's lifetime, so a plain, fast, uniform hash of the id is
// all that's needed to pick which of the fixed shards owns it.
func ShardFor(id uint64, numShards int) int {
	if numShards <= 0 {
		return 0
	}
	var buf [8]byte
	binary.BigEndian.PutUint64(buf[:], id)
	h := fnv.New64a()
	_, _ = h.Write(buf[:]) // hash.Hash.Write never errors
	return int(h.Sum64() % uint64(numShards))
}

// Router scatters/gathers requests across a sharded cluster, dialing each
// shard's current owner's gRPC API and reusing connections across calls.
type Router struct {
	resolver ShardResolver
	tenantID string

	dialOpts []grpc.DialOption

	mu     sync.Mutex
	conns  map[string]*grpc.ClientConn // API addr -> reused connection
	closed bool
}

// New creates a Router over resolver, scoping every request to tenantID
// (the reserved "default" tenant if empty). opts are used to dial every
// shard (TLS credentials, auth.Bearer for an API key); with none, shards
// are dialed without TLS.
func New(resolver ShardResolver, tenantID string, opts ...grpc.DialOption) *Router {
	if len(opts) == 0 {
		opts = []grpc.DialOption{grpc.WithTransportCredentials(insecure.NewCredentials())}
	}
	return &Router{resolver: resolver, tenantID: tenantID, dialOpts: opts, conns: make(map[string]*grpc.ClientConn)}
}

// Close closes every pooled connection.
func (r *Router) Close() error {
	r.mu.Lock()
	defer r.mu.Unlock()
	var firstErr error
	for addr, conn := range r.conns {
		if err := conn.Close(); err != nil && firstErr == nil {
			firstErr = fmt.Errorf("router: close conn to %s: %w", addr, err)
		}
	}
	clear(r.conns)
	r.closed = true
	return firstErr
}

func (r *Router) clientFor(addr string) (pb.NuclaDBClient, error) {
	r.mu.Lock()
	defer r.mu.Unlock()
	if r.closed {
		return nil, fmt.Errorf("router: closed")
	}
	if conn, ok := r.conns[addr]; ok {
		return pb.NewNuclaDBClient(conn), nil
	}
	conn, err := grpc.NewClient(addr, r.dialOpts...)
	if err != nil {
		return nil, fmt.Errorf("router: dial %s: %w", addr, err)
	}
	r.conns[addr] = conn
	return pb.NewNuclaDBClient(conn), nil
}

// tenantFor is the tenant a call to shard is scoped to.
func (r *Router) tenantFor(int) string { return r.tenantID }

func (r *Router) ownerClient(shard int) (pb.NuclaDBClient, error) {
	_, addr, err := r.resolver.ShardOwner(shard)
	if err != nil {
		return nil, fmt.Errorf("router: resolve shard %d owner: %w", shard, err)
	}
	return r.clientFor(addr)
}

// Insert routes id/vector to the single shard id hashes to.
func (r *Router) Insert(ctx context.Context, id uint64, vector []float32, metadata map[string]string) error {
	numShards := r.resolver.NumShards()
	if numShards <= 0 {
		return fmt.Errorf("router: resolver returned invalid shard count %d", numShards)
	}
	shard := ShardFor(id, numShards)
	client, err := r.ownerClient(shard)
	if err != nil {
		return err
	}
	_, err = client.Insert(ctx, &pb.InsertRequest{Vector: &pb.Vector{
		Id:       strconv.FormatUint(id, 10),
		Values:   vector,
		Metadata: metadata,
		TenantId: r.tenantFor(shard),
	}})
	return err
}

// Item is one vector in an InsertBatch call.
type Item struct {
	ID       uint64
	Vector   []float32
	Metadata map[string]string
}

// InsertBatch splits items by shard and sends each shard a single
// BatchUpsert, all shards in parallel, so each shard logs its part with one
// fsync. If a shard fails, the other shards' parts may still have been
// written; upserts are idempotent, so the caller can retry the whole batch.
func (r *Router) InsertBatch(ctx context.Context, items []Item) error {
	numShards := r.resolver.NumShards()
	if numShards <= 0 {
		return fmt.Errorf("router: resolver returned invalid shard count %d", numShards)
	}
	byShard := make(map[int][]*pb.Vector)
	for _, it := range items {
		shard := ShardFor(it.ID, numShards)
		byShard[shard] = append(byShard[shard], &pb.Vector{
			Id:       strconv.FormatUint(it.ID, 10),
			Values:   it.Vector,
			Metadata: it.Metadata,
			TenantId: r.tenantFor(shard),
		})
	}

	errs := make(chan error, len(byShard))
	for shard, vecs := range byShard {
		go func(shard int, vecs []*pb.Vector) {
			client, err := r.ownerClient(shard)
			if err == nil {
				_, err = client.BatchUpsert(ctx, &pb.BatchUpsertRequest{Vectors: vecs})
			}
			if err != nil {
				err = fmt.Errorf("shard %d: %w", shard, err)
			}
			errs <- err
		}(shard, vecs)
	}
	var firstErr error
	for range byShard {
		if err := <-errs; err != nil && firstErr == nil {
			firstErr = err
		}
	}
	return firstErr
}

// Delete routes id to the single shard it hashes to.
func (r *Router) Delete(ctx context.Context, id uint64) error {
	numShards := r.resolver.NumShards()
	if numShards <= 0 {
		return fmt.Errorf("router: resolver returned invalid shard count %d", numShards)
	}
	shard := ShardFor(id, numShards)
	client, err := r.ownerClient(shard)
	if err != nil {
		return err
	}
	_, err = client.Delete(ctx, &pb.DeleteRequest{Id: strconv.FormatUint(id, 10), TenantId: r.tenantFor(shard)})
	return err
}

// Match is one scored result from a scatter-gather Search, merged across
// shards.
type Match struct {
	ID       uint64
	Key      string // the API id: ID in decimal, or a string id
	Score    float32
	Metadata map[string]string
	Values   []float32 // only with SearchRequest.with_vectors
}

// PartialError reports shards that still failed after a retry. Search
// returns it together with the merged results of the shards that did
// answer, so a caller that can live with partial results checks for it
// with errors.As and keeps the matches; one that can't just sees an error.
type PartialError struct {
	Failed map[int]error // shard -> last error
}

func (e *PartialError) Error() string {
	shards := make([]int, 0, len(e.Failed))
	for s := range e.Failed {
		shards = append(shards, s)
	}
	sort.Ints(shards)
	msgs := make([]string, len(shards))
	for i, s := range shards {
		msgs[i] = e.Failed[s].Error()
	}
	return fmt.Sprintf("router: %d shard(s) failed: %s", len(shards), strings.Join(msgs, "; "))
}

func (e *PartialError) Unwrap() []error {
	errs := make([]error, 0, len(e.Failed))
	for _, err := range e.Failed {
		errs = append(errs, err)
	}
	return errs
}

// searchAttempts is how many times one shard is tried. The owner is
// resolved again before each try, so a retry after a failover reaches the
// newly promoted replica.
const searchAttempts = 2

// Search fans query out to every shard's current owner concurrently,
// waits for all of them, and merges each shard's own top-K results into
// one globally-ranked top-K. This is correct, not an approximation,
// because Insert/Delete route by ShardFor, so shards partition the id
// space disjointly: no result can appear on two shards needing
// deduplication, only re-ranking across shards' already-sorted lists.
//
// A shard that fails is retried once. If some shards still fail, Search
// returns the other shards' merged results with a *PartialError; if every
// shard fails, it returns no results.
func (r *Router) Search(ctx context.Context, query []float32, topK, efSearch int, filters map[string]string) ([]Match, error) {
	const maxInt32 = int(^uint32(0) >> 1)
	if topK <= 0 || topK > maxInt32 || efSearch < 0 || efSearch > maxInt32 {
		return nil, fmt.Errorf("router: invalid topK or efSearch")
	}

	var pbFilters []*pb.MetadataFilter
	for k, v := range filters {
		pbFilters = append(pbFilters, &pb.MetadataFilter{Key: k, Value: v})
	}
	return r.search(ctx, &pb.SearchRequest{
		Query:    query,
		TopK:     int32(topK),
		EfSearch: int32(efSearch),
		Filters:  pbFilters,
	}, r.tenantFor)
}

// rrfK and maxTopK match the server's: a match ranked r-th (from 1) in a
// list adds 1/(rrfK+r), and no request asks for more than maxTopK.
const (
	rrfK    = 60
	maxTopK = 1000
)

// search is Search for a ready request. A request with several parts
// (query vector, text, sparse) runs each part across every shard and
// fuses the merged lists once here: a shard's own fused score only ranks
// that shard's matches, so merging those would pick each shard's local
// winner over a better match elsewhere.
func (r *Router) search(ctx context.Context, req *pb.SearchRequest, tenantFor func(shard int) string) ([]Match, error) {
	var parts []*pb.SearchRequest
	only := func(set func(p *pb.SearchRequest)) {
		p := proto.Clone(req).(*pb.SearchRequest)
		p.Query, p.TextQuery, p.SparseQuery, p.MaxScore = nil, "", nil, nil
		set(p)
		parts = append(parts, p)
	}
	if len(req.GetQuery()) > 0 {
		only(func(p *pb.SearchRequest) { p.Query = req.GetQuery() })
	}
	if strings.TrimSpace(req.GetTextQuery()) != "" {
		only(func(p *pb.SearchRequest) { p.TextQuery = req.GetTextQuery() })
	}
	if len(req.GetSparseQuery().GetIndices()) > 0 {
		only(func(p *pb.SearchRequest) { p.SparseQuery = req.GetSparseQuery() })
	}
	if len(parts) < 2 {
		return r.searchShards(ctx, req, tenantFor)
	}

	topK := int(req.GetTopK())
	k := int32(min(maxTopK, max(4*topK, 50)))
	lists := make([][]Match, len(parts))
	errs := make([]error, len(parts))
	var wg sync.WaitGroup
	for i, p := range parts {
		p.TopK = k
		wg.Go(func() { lists[i], errs[i] = r.searchShards(ctx, p, tenantFor) })
	}
	wg.Wait()
	var partial error
	for _, err := range errs {
		var pe *PartialError
		if err != nil && !errors.As(err, &pe) {
			return nil, err
		}
		if err != nil {
			partial = err
		}
	}
	out := fuse(lists, topK)
	if req.MaxScore != nil {
		for i, m := range out {
			if m.Score > req.GetMaxScore() {
				out = out[:i]
				break
			}
		}
	}
	return out, partial
}

// fuse merges best-first lists by reciprocal rank fusion, scored as minus
// the fused score so lower is better, as everywhere else.
func fuse(lists [][]Match, topK int) []Match {
	score := map[uint64]float64{}
	first := map[uint64]Match{}
	for _, list := range lists {
		for rank, m := range list {
			score[m.ID] += 1 / float64(rrfK+rank+1)
			if _, ok := first[m.ID]; !ok {
				first[m.ID] = m
			}
		}
	}
	out := make([]Match, 0, len(score))
	for id, sc := range score {
		m := first[id]
		m.Score = float32(-sc)
		out = append(out, m)
	}
	sort.Slice(out, func(i, j int) bool {
		if out[i].Score != out[j].Score {
			return out[i].Score < out[j].Score
		}
		return out[i].ID < out[j].ID
	})
	return out[:min(topK, len(out))]
}

// askShards sends req to every shard, each copy scoped to the shard's
// tenant, retrying each one. A shard that never answered has a nil
// response and an entry in failed.
func (r *Router) askShards(ctx context.Context, req *pb.SearchRequest, tenantFor func(shard int) string) ([]*pb.SearchResponse, map[int]error, error) {
	numShards := r.resolver.NumShards()
	if numShards <= 0 {
		return nil, nil, fmt.Errorf("router: resolver returned invalid shard count %d", numShards)
	}
	resps := make([]*pb.SearchResponse, numShards)
	errs := make([]error, numShards)
	var wg sync.WaitGroup
	for shard := range numShards {
		wg.Go(func() {
			var err error
			for attempt := 0; attempt < searchAttempts && ctx.Err() == nil; attempt++ {
				var client pb.NuclaDBClient
				if client, err = r.ownerClient(shard); err != nil {
					continue
				}
				shardReq := proto.Clone(req).(*pb.SearchRequest)
				shardReq.TenantId = tenantFor(shard)
				if resps[shard], err = client.Search(ctx, shardReq); err == nil {
					return
				}
			}
			if err == nil {
				err = ctx.Err()
			}
			errs[shard] = fmt.Errorf("shard %d: %w", shard, err)
		})
	}
	wg.Wait()
	failed := map[int]error{}
	for shard, err := range errs {
		if err != nil {
			failed[shard] = err
		}
	}
	return resps, failed, nil
}

// withTextStats returns req carrying the BM25 counts summed over every
// shard, so each shard scores a text the way one store holding them all
// would. It costs one more round trip per text search. A shard that
// doesn't answer is left out; the search that follows reports it.
func (r *Router) withTextStats(ctx context.Context, req *pb.SearchRequest, tenantFor func(shard int) string) (*pb.SearchRequest, error) {
	ask := &pb.SearchRequest{TextQuery: req.GetTextQuery(), TextStatsOnly: true}
	resps, failed, err := r.askShards(ctx, ask, tenantFor)
	if err != nil {
		return nil, err
	}
	if len(failed) == len(resps) {
		return nil, &PartialError{Failed: failed}
	}
	sum := &pb.TextStats{DocFreq: map[string]uint64{}}
	for _, resp := range resps {
		st := resp.GetTextStats()
		sum.Docs += st.GetDocs()
		sum.Words += st.GetWords()
		for w, n := range st.GetDocFreq() {
			sum.DocFreq[w] += n
		}
	}
	out := proto.Clone(req).(*pb.SearchRequest)
	out.TextStats = sum
	return out, nil
}

// searchShards runs req on every shard and merges the results by score.
func (r *Router) searchShards(ctx context.Context, req *pb.SearchRequest, tenantFor func(shard int) string) ([]Match, error) {
	if strings.TrimSpace(req.GetTextQuery()) != "" && req.GetTextStats() == nil {
		var err error
		if req, err = r.withTextStats(ctx, req, tenantFor); err != nil {
			return nil, err
		}
	}
	topK := int(req.GetTopK())
	resps, failed, err := r.askShards(ctx, req, tenantFor)
	if err != nil {
		return nil, err
	}
	numShards := len(resps)

	var merged []Match
	for shard, resp := range resps {
		for _, m := range resp.GetMatches() {
			id, _, err := engine.ParseID(m.GetId())
			if err != nil {
				return nil, fmt.Errorf("shard %d: invalid match id %q: %w", shard, m.GetId(), err)
			}
			merged = append(merged, Match{ID: id, Key: m.GetId(), Score: m.GetScore(), Metadata: m.GetMetadata(), Values: m.GetValues()})
		}
	}

	// Ties go by id, as within a shard, so the top k is the one a single
	// store would pick.
	sort.Slice(merged, func(i, j int) bool {
		if merged[i].Score != merged[j].Score {
			return merged[i].Score < merged[j].Score
		}
		return merged[i].ID < merged[j].ID
	})
	if len(merged) > topK {
		merged = merged[:topK]
	}
	if len(failed) == numShards {
		return nil, &PartialError{Failed: failed}
	}
	if len(failed) > 0 {
		return merged, &PartialError{Failed: failed}
	}
	return merged, nil
}
