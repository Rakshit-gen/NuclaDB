package member

import (
	"cmp"
	"context"
	"errors"
	"math"
	"slices"
	"strings"
	"time"

	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	"github.com/Rakshit-gen/nucladb/internal/cluster/raft"
	"github.com/Rakshit-gen/nucladb/internal/engine"
	"github.com/Rakshit-gen/nucladb/internal/index/hnsw"
	pb "github.com/Rakshit-gen/nucladb/proto/nucladbv1"
)

var metricNames = map[pb.DistanceMetric]string{
	pb.DistanceMetric_DISTANCE_METRIC_COSINE: "cosine",
	pb.DistanceMetric_DISTANCE_METRIC_L2:     "l2",
	pb.DistanceMetric_DISTANCE_METRIC_DOT:    "dot",
}

// maxClusterTenantID leaves room for the "shard-N@" prefix within a
// tenant id's 128 bytes.
const maxClusterTenantID = 100

// leaderError turns a failed request to the Raft leader into a status.
func leaderError(err error) error {
	switch {
	case err == nil:
		return nil
	case strings.Contains(err.Error(), errTenantExists.Error()):
		return status.Error(codes.AlreadyExists, err.Error())
	case strings.Contains(err.Error(), errTenantMissing.Error()):
		return status.Error(codes.NotFound, err.Error())
	}
	return status.Error(codes.Unavailable, err.Error())
}

func checkQuota(q *pb.TenantQuota) error {
	if q.GetMaxVectors() < 0 || q.GetMaxQps() < 0 || math.IsNaN(q.GetMaxQps()) || math.IsInf(q.GetMaxQps(), 0) {
		return status.Error(codes.InvalidArgument, "quota values must be 0 (unlimited) or positive")
	}
	return nil
}

// CreateTenant adds a tenant to every shard of the cluster.
func (m *Member) CreateTenant(ctx context.Context, req *pb.CreateTenantRequest) (*pb.CreateTenantResponse, error) {
	id := req.GetTenantId()
	if !engine.ValidTenantID(id) || len(id) > maxClusterTenantID || strings.HasPrefix(id, "shard-") {
		return nil, status.Errorf(codes.InvalidArgument, "tenant ids in a cluster are 1-%d characters, follow the usual rules, and don't start with \"shard-\"", maxClusterTenantID)
	}
	if err := checkQuota(req.GetQuota()); err != nil {
		return nil, err
	}
	d := m.cfg.Default
	spec := raft.TenantSpec{
		ID: id, Dim: d.Dim, Metric: d.Metric, Index: d.Index,
		MaxVectors: req.GetQuota().GetMaxVectors(), MaxQPS: req.GetQuota().GetMaxQps(),
	}
	if req.GetDim() < 0 {
		return nil, status.Error(codes.InvalidArgument, engine.ErrBadIndexSpec.Error())
	}
	if req.GetDim() > 0 {
		spec.Dim = int(req.GetDim())
	}
	if req.GetMetric() != pb.DistanceMetric_DISTANCE_METRIC_UNSPECIFIED {
		name, ok := metricNames[req.GetMetric()]
		if !ok {
			return nil, status.Error(codes.InvalidArgument, engine.ErrBadIndexSpec.Error())
		}
		spec.Metric = name
	}
	if req.GetIndex() != "" {
		spec.Index = req.GetIndex()
	}
	if spec.Index == "" {
		spec.Index = "hnsw"
	}
	switch req.GetFsync() {
	case "", "always":
	case "interval":
		return nil, status.Error(codes.InvalidArgument, "cluster tenants require fsync=always")
	default:
		return nil, status.Errorf(codes.InvalidArgument, "bad index settings: fsync %q isn't always or interval", req.GetFsync())
	}
	if _, ok := hnsw.MetricByName(spec.Metric); !ok || (spec.Index != "hnsw" && spec.Index != "pq" && spec.Index != "sq8") || (spec.Index != "hnsw" && spec.Metric == "dot") {
		return nil, status.Error(codes.InvalidArgument, engine.ErrBadIndexSpec.Error())
	}
	if _, err := m.toLeader(ctx, opSetTenant, tenantRequest{Spec: spec, Create: true}); err != nil {
		return nil, leaderError(err)
	}
	// Return once every shard's leader has made its copy, so writes
	// straight after don't find the tenant missing.
	wait, cancel := context.WithTimeout(ctx, 30*time.Second)
	defer cancel()
	for {
		_, err := m.Service.Count(wait, &pb.CountRequest{TenantId: id})
		if err == nil {
			return &pb.CreateTenantResponse{}, nil
		}
		select {
		case <-wait.Done():
			return nil, status.Errorf(codes.Unavailable, "tenant %s is created, but not every shard has it yet: %v", id, err)
		case <-time.After(50 * time.Millisecond):
		}
	}
}

// DeleteTenant removes a tenant from every shard.
func (m *Member) DeleteTenant(ctx context.Context, req *pb.DeleteTenantRequest) (*pb.DeleteTenantResponse, error) {
	if req.GetTenantId() == engine.DefaultTenant || req.GetTenantId() == "" {
		return nil, status.Error(codes.InvalidArgument, "the default tenant can't be deleted")
	}
	if _, err := m.toLeader(ctx, opDeleteTenant, req.GetTenantId()); err != nil {
		return nil, leaderError(err)
	}
	return &pb.DeleteTenantResponse{}, nil
}

// SetQuota changes a tenant's limits on every shard. MaxVectors is split
// across shards with a quarter to spare for uneven spread, and each
// shard enforces MaxQPS on its own.
func (m *Member) SetQuota(ctx context.Context, req *pb.SetQuotaRequest) (*pb.SetQuotaResponse, error) {
	if err := checkQuota(req.GetQuota()); err != nil {
		return nil, err
	}
	id := req.GetTenantId()
	if id == "" {
		id = engine.DefaultTenant
	}
	spec, ok := m.node.State().Tenants[id]
	if !ok {
		return nil, status.Error(codes.NotFound, engine.ErrTenantNotFound.Error())
	}
	spec.MaxVectors, spec.MaxQPS = req.GetQuota().GetMaxVectors(), req.GetQuota().GetMaxQps()
	if _, err := m.toLeader(ctx, opSetTenant, tenantRequest{Spec: spec, Update: true}); err != nil {
		return nil, leaderError(err)
	}
	return &pb.SetQuotaResponse{}, nil
}

// ListTenants lists the cluster's tenants, counting each one's vectors
// across its shards.
func (m *Member) ListTenants(ctx context.Context, _ *pb.ListTenantsRequest) (*pb.ListTenantsResponse, error) {
	tenants := m.node.State().Tenants
	ids := make([]string, 0, len(tenants))
	for id := range tenants {
		ids = append(ids, id)
	}
	slices.Sort(ids)
	resp := &pb.ListTenantsResponse{}
	var errs []error
	for _, id := range ids {
		t := tenants[id]
		count, err := m.Service.Count(ctx, &pb.CountRequest{TenantId: id})
		openErr := ""
		if status.Code(err) == codes.FailedPrecondition {
			// A damaged shard copy: list the tenant with why, rather than
			// failing the whole listing over one tenant.
			openErr, err = status.Convert(err).Message(), nil
		}
		errs = append(errs, err)
		metric := pb.DistanceMetric_DISTANCE_METRIC_UNSPECIFIED
		for e, n := range metricNames {
			if n == t.Metric {
				metric = e
			}
		}
		resp.Tenants = append(resp.Tenants, &pb.TenantInfo{
			TenantId:    id,
			VectorCount: count.GetCount(),
			Quota:       &pb.TenantQuota{MaxVectors: t.MaxVectors, MaxQps: t.MaxQPS},
			Dim:         int32(t.Dim),
			Metric:      metric,
			Index:       t.Index,
			OpenError:   openErr,
			Fsync:       cmp.Or(t.Fsync, "always"),
		})
	}
	if err := errors.Join(errs...); err != nil {
		return nil, status.Errorf(codes.Unavailable, "counting tenants: %v", err)
	}
	return resp, nil
}
