package router

import (
	"context"
	"errors"
	"slices"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/proto"

	"github.com/Rakshit-gen/nucladb/internal/api/writeoutcome"
	"github.com/Rakshit-gen/nucladb/internal/engine"
	pb "github.com/Rakshit-gen/nucladb/proto/nucladbv1"
)

const (
	shardTenantPrefix = "shard-"
	defaultTenant     = "default"
)

// ShardTenant is the local tenant a cluster node keeps tenant's part of
// shard in: "shard-N" for the default tenant, "shard-N@tenant" otherwise.
func ShardTenant(tenant string, shard int) string {
	name := shardTenantPrefix + strconv.Itoa(shard)
	if tenant == "" || tenant == defaultTenant {
		return name
	}
	return name + "@" + tenant
}

// ParseShardTenant splits a ShardTenant name.
func ParseShardTenant(name string) (tenant string, shard int, ok bool) {
	rest, ok := strings.CutPrefix(name, shardTenantPrefix)
	if !ok {
		return "", 0, false
	}
	num, tenant, hasTenant := strings.Cut(rest, "@")
	if hasTenant && tenant == "" {
		return "", 0, false
	}
	if !hasTenant {
		tenant = defaultTenant
	}
	n, err := strconv.ParseUint(num, 10, 31)
	if err != nil || num == "" || (len(num) > 1 && num[0] == '0') {
		return "", 0, false
	}
	return tenant, int(n), true
}

// IsShardTenant reports whether name is a ShardTenant name.
func IsShardTenant(name string) bool {
	_, _, ok := ParseShardTenant(name)
	return ok
}

// Service serves a cluster's tenants: each data RPC goes to the nodes
// that lead the shards its ids hash to, where it lands in a ShardTenant.
// The API server hands it calls after checking the caller's key. RPCs it
// doesn't implement return Unimplemented.
type Service struct {
	pb.UnimplementedNuclaDBServer
	r *Router
	// retryFor bounds how long a write keeps retrying while a shard has
	// no reachable leader, such as during a failover.
	retryFor time.Duration
}

// NewService routes over resolver, dialing shard owners with opts.
func NewService(resolver ShardResolver, opts ...grpc.DialOption) *Service {
	return &Service{r: New(resolver, "", opts...), retryFor: 5 * time.Second}
}

// Close closes every pooled connection.
func (s *Service) Close() error { return s.r.Close() }

// parseID is the engine number id routes by (see engine.ParseID). The
// shard gets the id as given and does the rest.
func parseID(id string) (uint64, error) {
	n, _, err := engine.ParseID(id)
	if err != nil {
		return 0, status.Error(codes.InvalidArgument, err.Error())
	}
	return n, nil
}

func (s *Service) numShards() (int, error) {
	n := s.r.resolver.NumShards()
	if n <= 0 {
		return 0, status.Error(codes.Unavailable, "router: no shards")
	}
	return n, nil
}

// retryable is a failure a call to the shard's next leader may not have:
// the node is down, or it isn't (or is no longer) the shard's leader.
// Nodes before 0.3 said "doesn't lead shard" with FailedPrecondition,
// which now also means a full quota, and that one is final.
func retryable(err error) bool {
	st := status.Convert(err)
	return st.Code() == codes.Unavailable ||
		(st.Code() == codes.FailedPrecondition && strings.Contains(st.Message(), "doesn't lead shard"))
}

// onShard retries reads and writes explicitly rejected before storage.
func (s *Service) onShard(ctx context.Context, shard int, write bool, call func(pb.NuclaDBClient) error) error {
	deadline := time.Now().Add(s.retryFor)
	wait := 50 * time.Millisecond
	for {
		if err := ctx.Err(); err != nil {
			stopped := status.FromContextError(err).Err()
			if write {
				return writeoutcome.NotStarted(stopped)
			}
			return stopped
		}
		c, err := s.r.ownerClient(shard)
		if err != nil {
			err = writeoutcome.NotStarted(status.Error(codes.Unavailable, err.Error()))
		} else {
			err = call(c)
		}
		if err == nil || !retryable(err) {
			return err
		}
		if write && !writeoutcome.IsNotStarted(err) {
			return status.Errorf(codes.Unavailable, "shard %d write outcome is unknown: %s", shard, status.Convert(err).Message())
		}
		stopped := status.Errorf(codes.Unavailable, "shard %d has no reachable leader (%s)", shard, status.Convert(err).Message())
		if time.Now().After(deadline) {
			if write {
				return writeoutcome.NotStarted(stopped)
			}
			return stopped
		}
		select {
		case <-ctx.Done():
		case <-time.After(wait):
		}
		wait = min(2*wait, 500*time.Millisecond)
	}
}

func (s *Service) Insert(ctx context.Context, req *pb.InsertRequest) (*pb.InsertResponse, error) {
	v := req.GetVector()
	id, err := parseID(v.GetId())
	if err != nil {
		return nil, err
	}
	n, err := s.numShards()
	if err != nil {
		return nil, err
	}
	shard := ShardFor(id, n)
	err = s.onShard(ctx, shard, true, func(c pb.NuclaDBClient) error {
		_, err := c.Insert(ctx, &pb.InsertRequest{Vector: forShard(v, ShardTenant(v.GetTenantId(), shard)), IfSequence: req.IfSequence})
		return err
	})
	if err != nil {
		return nil, err
	}
	return &pb.InsertResponse{Id: v.GetId()}, nil
}

// BatchUpsert sends each shard its part in parallel. On failure it reports
// which parts were acknowledged and which were rejected before storage.
func (s *Service) BatchUpsert(ctx context.Context, req *pb.BatchUpsertRequest) (*pb.BatchUpsertResponse, error) {
	n, err := s.numShards()
	if err != nil {
		return nil, writeoutcome.NotStarted(err)
	}
	type shardBatch struct {
		vectors []*pb.Vector
		indices []int
		err     error
	}
	byShard := make(map[int]*shardBatch)
	for i, v := range req.GetVectors() {
		id, err := parseID(v.GetId())
		if err != nil {
			return nil, err
		}
		shard := ShardFor(id, n)
		batch := byShard[shard]
		if batch == nil {
			batch = &shardBatch{}
			byShard[shard] = batch
		}
		tenant := v.GetTenantId()
		if tenant == "" {
			tenant = req.GetTenantId()
		}
		batch.vectors = append(batch.vectors, forShard(v, ShardTenant(tenant, shard)))
		batch.indices = append(batch.indices, i)
	}
	var wg sync.WaitGroup
	for shard, batch := range byShard {
		wg.Go(func() {
			batch.err = s.onShard(ctx, shard, true, func(c pb.NuclaDBClient) error {
				_, err := c.BatchUpsert(ctx, &pb.BatchUpsertRequest{Vectors: batch.vectors})
				return err
			})
		})
	}
	wg.Wait()
	var first error
	var firstShard int
	for shard, batch := range byShard {
		if batch.err != nil && (first == nil || shard < firstShard) {
			first, firstShard = batch.err, shard
		}
	}
	if first == nil {
		return &pb.BatchUpsertResponse{Upserted: int64(len(req.GetVectors()))}, nil
	}
	var confirmed, notStarted []int
	for _, batch := range byShard {
		switch {
		case batch.err == nil:
			confirmed = append(confirmed, batch.indices...)
		case writeoutcome.IsNotStarted(batch.err):
			notStarted = append(notStarted, batch.indices...)
		}
	}
	unknown := len(req.GetVectors()) - len(confirmed) - len(notStarted)
	metadata := map[string]string{
		"confirmed":   strconv.Itoa(len(confirmed)),
		"not_started": strconv.Itoa(len(notStarted)),
		"unknown":     strconv.Itoa(unknown),
	}
	confirmedIndices, notStartedIndices := indexRanges(confirmed), indexRanges(notStarted)
	// Keep status trailers small even when a large batch alternates shards.
	if len(confirmedIndices)+len(notStartedIndices) <= 2048 {
		metadata["confirmed_indices"] = confirmedIndices
		metadata["not_started_indices"] = notStartedIndices
	}
	code := status.Code(first)
	// REST SDKs automatically replay a rate-limited batch.
	if code == codes.ResourceExhausted && len(notStarted) != len(req.GetVectors()) {
		code = codes.Aborted
	}
	err = status.Errorf(code, "batch incomplete (%d confirmed, %d not started, %d unknown); shard %d: %s",
		len(confirmed), len(notStarted), unknown, firstShard, status.Convert(first).Message())
	return nil, writeoutcome.WithInfo(err, writeoutcome.BatchIncomplete, metadata)
}

func indexRanges(indices []int) string {
	slices.Sort(indices)
	var out strings.Builder
	for i := 0; i < len(indices) && out.Len() <= 2048; i++ {
		if i > 0 {
			out.WriteByte(',')
		}
		out.WriteString(strconv.Itoa(indices[i]))
		start := i
		for i+1 < len(indices) && indices[i+1] == indices[i]+1 {
			i++
		}
		if i > start {
			out.WriteByte('-')
			out.WriteString(strconv.Itoa(indices[i]))
		}
	}
	return out.String()
}

// byID runs call on the shard id hashes to, with that shard's tenant name.
func (s *Service) byID(ctx context.Context, idStr, tenant string, write bool, call func(c pb.NuclaDBClient, shardTenant string) error) error {
	id, err := parseID(idStr)
	if err != nil {
		return err
	}
	n, err := s.numShards()
	if err != nil {
		return err
	}
	shard := ShardFor(id, n)
	return s.onShard(ctx, shard, write, func(c pb.NuclaDBClient) error { return call(c, ShardTenant(tenant, shard)) })
}

func (s *Service) Delete(ctx context.Context, req *pb.DeleteRequest) (*pb.DeleteResponse, error) {
	var resp *pb.DeleteResponse
	err := s.byID(ctx, req.GetId(), req.GetTenantId(), true, func(c pb.NuclaDBClient, t string) (err error) {
		resp, err = c.Delete(ctx, &pb.DeleteRequest{Id: req.GetId(), TenantId: t})
		return err
	})
	return resp, err
}

func (s *Service) Get(ctx context.Context, req *pb.GetRequest) (*pb.GetResponse, error) {
	var resp *pb.GetResponse
	err := s.byID(ctx, req.GetId(), req.GetTenantId(), false, func(c pb.NuclaDBClient, t string) (err error) {
		resp, err = c.Get(ctx, &pb.GetRequest{Id: req.GetId(), TenantId: t})
		return err
	})
	if err != nil {
		return nil, err
	}
	if v := resp.GetVector(); v != nil {
		v.TenantId = req.GetTenantId()
	}
	return resp, nil
}

func (s *Service) UpdateMetadata(ctx context.Context, req *pb.UpdateMetadataRequest) (*pb.UpdateMetadataResponse, error) {
	var resp *pb.UpdateMetadataResponse
	err := s.byID(ctx, req.GetId(), req.GetTenantId(), true, func(c pb.NuclaDBClient, t string) (err error) {
		resp, err = c.UpdateMetadata(ctx, &pb.UpdateMetadataRequest{Id: req.GetId(), Metadata: req.GetMetadata(), TenantId: t})
		return err
	})
	return resp, err
}

// forShard is v addressed to a shard tenant, every other field kept.
func forShard(v *pb.Vector, tenant string) *pb.Vector {
	out := proto.Clone(v).(*pb.Vector)
	out.TenantId = tenant
	return out
}

// Search fails the whole call if any shard fails, rather than returning
// results that silently miss a shard's vectors.
func (s *Service) Search(ctx context.Context, req *pb.SearchRequest) (*pb.SearchResponse, error) {
	tenant := req.GetTenantId()
	matches, err := s.r.search(ctx, req, func(shard int) string { return ShardTenant(tenant, shard) })
	if err != nil {
		var partial *PartialError
		if errors.As(err, &partial) {
			return nil, status.Error(codes.Unavailable, err.Error())
		}
		return nil, err
	}
	out := make([]*pb.ScoredVector, len(matches))
	for i, m := range matches {
		out[i] = &pb.ScoredVector{Id: m.Key, Score: m.Score, Metadata: m.Metadata, Values: m.Values}
	}
	return &pb.SearchResponse{Matches: out}, nil
}

// eachShard runs call on every shard at once and returns the first error.
func (s *Service) eachShard(ctx context.Context, write bool, call func(shard int, c pb.NuclaDBClient) error) error {
	n, err := s.numShards()
	if err != nil {
		return err
	}
	errs := make([]error, n)
	var wg sync.WaitGroup
	for shard := range n {
		wg.Add(1)
		go func() {
			defer wg.Done()
			errs[shard] = s.onShard(ctx, shard, write, func(c pb.NuclaDBClient) error { return call(shard, c) })
		}()
	}
	wg.Wait()
	return errors.Join(errs...)
}

// DeleteByFilter runs on every shard's leader and sums what they deleted.
// A failed call can leave some shards with completed deletions.
func (s *Service) DeleteByFilter(ctx context.Context, req *pb.DeleteByFilterRequest) (*pb.DeleteByFilterResponse, error) {
	var total atomic.Int64
	err := s.eachShard(ctx, true, func(shard int, c pb.NuclaDBClient) error {
		resp, err := c.DeleteByFilter(ctx, &pb.DeleteByFilterRequest{TenantId: ShardTenant(req.GetTenantId(), shard), Filters: req.GetFilters()})
		if err == nil {
			total.Add(resp.GetDeleted())
		}
		return err
	})
	if err != nil {
		return nil, firstStatus(err)
	}
	return &pb.DeleteByFilterResponse{Deleted: total.Load()}, nil
}

// Count sums every shard's count. It fails if any shard can't answer.
func (s *Service) Count(ctx context.Context, req *pb.CountRequest) (*pb.CountResponse, error) {
	var mu sync.Mutex
	var total int64
	err := s.eachShard(ctx, false, func(shard int, c pb.NuclaDBClient) error {
		resp, err := c.Count(ctx, &pb.CountRequest{TenantId: ShardTenant(req.GetTenantId(), shard)})
		if err == nil {
			mu.Lock()
			total += resp.GetCount()
			mu.Unlock()
		}
		return err
	})
	if err != nil {
		return nil, firstStatus(err)
	}
	return &pb.CountResponse{Count: total}, nil
}

// firstStatus unwraps a joined error to its first gRPC status, so the
// caller sees a meaningful code.
func firstStatus(err error) error {
	if j, ok := err.(interface{ Unwrap() []error }); ok {
		for _, e := range j.Unwrap() {
			if e != nil {
				return e
			}
		}
	}
	return err
}

// List merges every shard's page. Ids are listed in increasing order and
// the page token is the next id to start from, the same as on one node.
func (s *Service) List(ctx context.Context, req *pb.ListRequest) (*pb.ListResponse, error) {
	size := int(req.GetPageSize())
	if size == 0 {
		size = 100
	}
	var mu sync.Mutex
	var ids []uint64
	keys := map[uint64]string{}
	more := false
	err := s.eachShard(ctx, false, func(shard int, c pb.NuclaDBClient) error {
		resp, err := c.List(ctx, &pb.ListRequest{TenantId: ShardTenant(req.GetTenantId(), shard), PageToken: req.GetPageToken(), PageSize: req.GetPageSize(), Filters: req.GetFilters()})
		if err != nil {
			return err
		}
		mu.Lock()
		defer mu.Unlock()
		more = more || resp.GetNextPageToken() != ""
		for _, id := range resp.GetIds() {
			n, _, err := engine.ParseID(id)
			if err != nil {
				return status.Errorf(codes.Internal, "shard %d listed id %q", shard, id)
			}
			ids = append(ids, n)
			keys[n] = id
		}
		return nil
	})
	if err != nil {
		return nil, firstStatus(err)
	}
	slices.Sort(ids)
	if len(ids) > size {
		ids, more = ids[:size], true
	}
	resp := &pb.ListResponse{Ids: make([]string, len(ids))}
	for i, id := range ids {
		resp.Ids[i] = keys[id]
	}
	if more && len(ids) > 0 {
		resp.NextPageToken = strconv.FormatUint(ids[len(ids)-1]+1, 10)
	}
	return resp, nil
}
