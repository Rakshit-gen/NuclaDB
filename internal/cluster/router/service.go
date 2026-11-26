package router

import (
	"context"
	"errors"
	"strconv"
	"strings"
	"sync"

	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	pb "github.com/Rakshit-gen/nucladb/proto/nucladbv1"
)

const shardTenantPrefix = "shard-"

// ShardTenant is the tenant a cluster node keeps shard's vectors in.
func ShardTenant(shard int) string { return shardTenantPrefix + strconv.Itoa(shard) }

// IsShardTenant reports whether tenantID names a shard (see ShardTenant).
func IsShardTenant(tenantID string) bool {
	n, ok := strings.CutPrefix(tenantID, shardTenantPrefix)
	if !ok || n == "" {
		return false
	}
	_, err := strconv.ParseUint(n, 10, 31)
	return err == nil
}

// Service serves the cluster's default tenant: each data RPC goes to the
// shards that own its ids, where it lands in tenant ShardTenant(shard).
// The API server hands it default-tenant calls after checking the
// caller's key. RPCs it doesn't implement return Unimplemented.
type Service struct {
	pb.UnimplementedNuclaDBServer
	r *Router
}

// NewService routes over resolver, dialing shard owners with opts.
func NewService(resolver ShardResolver, opts ...grpc.DialOption) *Service {
	r := New(resolver, "", opts...)
	r.shardTenants = true
	return &Service{r: r}
}

// Close closes every pooled connection.
func (s *Service) Close() error { return s.r.Close() }

func parseID(id string) (uint64, error) {
	n, err := strconv.ParseUint(id, 10, 64)
	if err != nil {
		return 0, status.Errorf(codes.InvalidArgument, "id must be a decimal uint64, got %q", id)
	}
	return n, nil
}

// owner returns the client and tenant for the shard id hashes to.
func (s *Service) owner(id uint64) (pb.NuclaDBClient, string, error) {
	n := s.r.resolver.NumShards()
	if n <= 0 {
		return nil, "", status.Error(codes.Unavailable, "router: no shards")
	}
	shard := ShardFor(id, n)
	c, err := s.r.ownerClient(shard)
	if err != nil {
		return nil, "", status.Error(codes.Unavailable, err.Error())
	}
	return c, ShardTenant(shard), nil
}

func (s *Service) Insert(ctx context.Context, req *pb.InsertRequest) (*pb.InsertResponse, error) {
	v := req.GetVector()
	id, err := parseID(v.GetId())
	if err != nil {
		return nil, err
	}
	if err := s.r.Insert(ctx, id, v.GetValues(), v.GetMetadata()); err != nil {
		return nil, err
	}
	return &pb.InsertResponse{Id: v.GetId()}, nil
}

func (s *Service) BatchUpsert(ctx context.Context, req *pb.BatchUpsertRequest) (*pb.BatchUpsertResponse, error) {
	items := make([]Item, len(req.GetVectors()))
	for i, v := range req.GetVectors() {
		id, err := parseID(v.GetId())
		if err != nil {
			return nil, err
		}
		items[i] = Item{ID: id, Vector: v.GetValues(), Metadata: v.GetMetadata()}
	}
	if err := s.r.InsertBatch(ctx, items); err != nil {
		return nil, err
	}
	return &pb.BatchUpsertResponse{Upserted: int64(len(items))}, nil
}

func (s *Service) Delete(ctx context.Context, req *pb.DeleteRequest) (*pb.DeleteResponse, error) {
	id, err := parseID(req.GetId())
	if err != nil {
		return nil, err
	}
	if err := s.r.Delete(ctx, id); err != nil {
		return nil, err
	}
	return &pb.DeleteResponse{Deleted: true}, nil
}

// Search fails the whole call if any shard fails, rather than returning
// results that silently miss a shard's vectors.
func (s *Service) Search(ctx context.Context, req *pb.SearchRequest) (*pb.SearchResponse, error) {
	matches, err := s.r.search(ctx, req)
	if err != nil {
		var partial *PartialError
		if errors.As(err, &partial) {
			return nil, status.Error(codes.Unavailable, err.Error())
		}
		return nil, err
	}
	out := make([]*pb.ScoredVector, len(matches))
	for i, m := range matches {
		out[i] = &pb.ScoredVector{Id: strconv.FormatUint(m.ID, 10), Score: m.Score, Metadata: m.Metadata}
	}
	return &pb.SearchResponse{Matches: out}, nil
}

func (s *Service) Get(ctx context.Context, req *pb.GetRequest) (*pb.GetResponse, error) {
	id, err := parseID(req.GetId())
	if err != nil {
		return nil, err
	}
	c, tenant, err := s.owner(id)
	if err != nil {
		return nil, err
	}
	resp, err := c.Get(ctx, &pb.GetRequest{Id: req.GetId(), TenantId: tenant})
	if err != nil {
		return nil, err
	}
	if v := resp.GetVector(); v != nil {
		v.TenantId = req.GetTenantId()
	}
	return resp, nil
}

func (s *Service) UpdateMetadata(ctx context.Context, req *pb.UpdateMetadataRequest) (*pb.UpdateMetadataResponse, error) {
	id, err := parseID(req.GetId())
	if err != nil {
		return nil, err
	}
	c, tenant, err := s.owner(id)
	if err != nil {
		return nil, err
	}
	return c.UpdateMetadata(ctx, &pb.UpdateMetadataRequest{Id: req.GetId(), Metadata: req.GetMetadata(), TenantId: tenant})
}

// Count sums every shard's count. It fails if any shard can't answer.
func (s *Service) Count(ctx context.Context, _ *pb.CountRequest) (*pb.CountResponse, error) {
	n := s.r.resolver.NumShards()
	counts := make([]int64, n)
	errs := make([]error, n)
	var wg sync.WaitGroup
	for shard := range n {
		wg.Add(1)
		go func() {
			defer wg.Done()
			c, err := s.r.ownerClient(shard)
			if err != nil {
				errs[shard] = status.Error(codes.Unavailable, err.Error())
				return
			}
			resp, err := c.Count(ctx, &pb.CountRequest{TenantId: ShardTenant(shard)})
			counts[shard], errs[shard] = resp.GetCount(), err
		}()
	}
	wg.Wait()
	var total int64
	for shard := range n {
		if errs[shard] != nil {
			return nil, errs[shard]
		}
		total += counts[shard]
	}
	return &pb.CountResponse{Count: total}, nil
}
