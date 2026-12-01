// Package grpc implements the NuclaDB gRPC service by translating protobuf
// requests into calls on internal/engine.Store. IDs are exchanged as
// decimal strings over the wire (matching common vector-DB client
// ergonomics) but stored internally as uint64, since the HNSW graph keys
// nodes by uint64 for compact adjacency-list storage.
package grpc

import (
	"context"
	"errors"
	"log"
	"maps"
	"math"
	"runtime"
	"slices"
	"strconv"
	"strings"
	"sync"
	"time"

	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/metadata"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/proto"

	"github.com/Rakshit-gen/nucladb/internal/api/writeoutcome"
	"github.com/Rakshit-gen/nucladb/internal/auth"
	"github.com/Rakshit-gen/nucladb/internal/engine"
	"github.com/Rakshit-gen/nucladb/internal/index/hnsw"
	pb "github.com/Rakshit-gen/nucladb/proto/nucladbv1"
)

// Server implements pb.NuclaDBServer over a tenant-isolated Store. Every
// data RPC's tenant_id is passed straight through to the Store, which
// resolves an empty tenant_id to engine.DefaultTenant.
type Server struct {
	pb.UnimplementedNuclaDBServer
	store *engine.Store
	keys  *auth.Keys // nil: no API keys required

	requireTenant bool // refuse data calls with an empty tenant_id

	cluster Cluster // nil: single node

	searchMu       sync.Mutex
	searchActive   [2]int
	heavyActive    chan struct{}
	heavyPending   chan struct{}
	searchByTenant map[searchSlot]int
	searchFreed    chan struct{} // closed when a search slot frees; nil if nobody waits
}

// Cluster is what a cluster node hands the server (see
// internal/cluster/member).
type Cluster interface {
	// The cluster's tenants, data and admin RPCs alike, go here once the
	// caller's key is checked, carrying that key on to the other nodes.
	pb.NuclaDBServer
	// ShardOf reports whether tenantID names one of this node's local
	// shard tenants, and which cluster tenant it's part of. Shard
	// tenants are served locally, to keys allowed on that cluster tenant.
	ShardOf(tenantID string) (clusterTenant string, ok bool)
	// BeforeWrite refuses a write to a shard tenant this node doesn't
	// lead. On success the caller applies the write and then calls done,
	// so a shard handover can wait out writes already admitted.
	// AfterWrite returns once the write is replicated as far as the
	// cluster requires.
	BeforeWrite(ctx context.Context, tenantID string) (done func(), err error)
	AfterWrite(ctx context.Context, tenantID string) error
	// BeforeRead refuses a read of a shard tenant this node doesn't lead
	// and returns once the read can't see a write the cluster could lose.
	BeforeRead(ctx context.Context, tenantID string) (func(), error)
}

// ServeCluster puts the server in cluster mode.
func (s *Server) ServeCluster(c Cluster) { s.cluster = c }

// routed reports whether a call for tenantID goes to the cluster.
func (s *Server) routed(tenantID string) bool {
	if s.cluster == nil {
		return false
	}
	_, shard := s.cluster.ShardOf(tenantID)
	return !shard
}

// localWrite wraps a write to a local tenant with the cluster's checks.
func (s *Server) localWrite(ctx context.Context, tenantID string, write func() error) error {
	if s.cluster == nil {
		return write()
	}
	done, err := s.cluster.BeforeWrite(ctx, tenantID)
	if err != nil {
		return writeoutcome.NotStarted(err)
	}
	defer done()
	if err := write(); err != nil {
		return err
	}
	return s.cluster.AfterWrite(ctx, tenantID)
}

// localRead holds the cluster read fence until done is called.
func (s *Server) localRead(ctx context.Context, tenantID string) (func(), error) {
	if s.cluster == nil {
		return func() {}, nil
	}
	return s.cluster.BeforeRead(ctx, tenantID)
}

// forward returns ctx with the caller's key set for an outgoing call.
func forward(ctx context.Context) context.Context {
	if key := auth.KeyFrom(ctx); key != "" {
		return metadata.AppendToOutgoingContext(ctx, "authorization", "Bearer "+key)
	}
	return ctx
}

// RequireKeys makes every RPC check the caller's API key against keys.
// Callers must also install auth.UnaryServerInterceptor (or, for REST,
// put the key in the context with auth.WithKey).
func (s *Server) RequireKeys(keys *auth.Keys) { s.keys = keys }

// RequireTenant makes data calls without a tenant_id fail instead of
// using the default tenant, so a client that forgot to set it finds out
// on its first call rather than after writing into the wrong place.
func (s *Server) RequireTenant() { s.requireTenant = true }

func (s *Server) allow(ctx context.Context, tenantID string, admin bool) error {
	if s.requireTenant && !admin && tenantID == "" {
		return status.Error(codes.InvalidArgument, "tenant_id is required on this server (nucladbd -require-tenant)")
	}
	if s.keys == nil {
		return nil
	}
	if s.cluster != nil {
		if t, ok := s.cluster.ShardOf(tenantID); ok {
			tenantID = t
		}
	}
	switch err := s.keys.Allow(ctx, tenantID, admin); {
	case errors.Is(err, auth.ErrNoKey):
		return status.Error(codes.Unauthenticated, strings.TrimPrefix(err.Error(), "auth: "))
	case err != nil:
		return status.Error(codes.PermissionDenied, strings.TrimPrefix(err.Error(), "auth: "))
	}
	return nil
}

// KnownKey is nil if keys aren't required or ctx carries a valid key, for
// checks that run before a request body is read (see the REST gateway).
func (s *Server) KnownKey(ctx context.Context) error {
	if s.keys == nil {
		return nil
	}
	if err := s.keys.Known(ctx); err != nil {
		return status.Error(codes.Unauthenticated, strings.TrimPrefix(err.Error(), "auth: "))
	}
	return nil
}

// New wraps store as a gRPC service.
func New(store *engine.Store) *Server {
	return NewWithExpensiveSearchLimit(store, 0)
}

const maxConcurrentSearches = 128

// MaxExpensiveSearchLimit leaves at least one local execution slot for light work.
const MaxExpensiveSearchLimit = maxConcurrentSearches - 1

// NewWithExpensiveSearchLimit sets the maximum number of expensive local
// searches that can run at once. Zero uses half the Go CPU parallelism.
func NewWithExpensiveSearchLimit(store *engine.Store, limit int) *Server {
	if limit == 0 {
		limit = min(MaxExpensiveSearchLimit, max(1, runtime.GOMAXPROCS(0)/2))
	}
	return &Server{
		store:        store,
		heavyActive:  make(chan struct{}, limit),
		heavyPending: make(chan struct{}, maxConcurrentSearches),
	}
}

var metricNames = map[pb.DistanceMetric]string{
	pb.DistanceMetric_DISTANCE_METRIC_COSINE: "cosine",
	pb.DistanceMetric_DISTANCE_METRIC_L2:     "l2",
	pb.DistanceMetric_DISTANCE_METRIC_DOT:    "dot",
}

func metricEnum(name string) pb.DistanceMetric {
	for m, n := range metricNames {
		if n == name {
			return m
		}
	}
	return pb.DistanceMetric_DISTANCE_METRIC_UNSPECIFIED
}

// Caps on per-search work, so one request can't ask the server to walk
// the whole graph or sort millions of results.
const (
	MaxTopK = 1000
	MaxEf   = 10000
)

// parseID maps an API id to the engine's number and the owner string a
// stored vector there must carry (see engine.ParseID).
func parseID(s string) (uint64, string, error) {
	id, owner, err := engine.ParseID(s)
	if err != nil {
		return 0, "", status.Error(codes.InvalidArgument, err.Error())
	}
	return id, owner, nil
}

// writeMeta is md as stored for a write to an id with this owner. Keys
// starting with 0x1e are reserved for the server.
func writeMeta(md map[string]string, owner string) (map[string]string, error) {
	for k := range md {
		if strings.HasPrefix(k, "\x1e") {
			return nil, status.Errorf(codes.InvalidArgument, "metadata key %q: keys can't start with the byte 0x1e", k)
		}
	}
	return engine.WithOwner(md, owner), nil
}

// writeVectorMeta is writeMeta plus v's text, sparse and named vectors.
func (s *Server) writeVectorMeta(v *pb.Vector, owner string) (map[string]string, error) {
	md, err := writeMeta(v.GetMetadata(), owner)
	if err != nil {
		return nil, err
	}
	if n := len(v.GetNamedVectors()); n > engine.MaxNamedVectors {
		return nil, status.Errorf(codes.InvalidArgument, "at most %d named vectors per vector, got %d", engine.MaxNamedVectors, n)
	}
	if len(v.GetNamedVectors()) > 0 {
		md = maps.Clone(md) // writeMeta may hand back the request's own map
		if md == nil {
			md = map[string]string{}
		}
	}
	for name, dv := range v.GetNamedVectors() {
		if max := s.store.MaxDim(); len(dv.GetValues()) > max {
			return nil, status.Errorf(codes.InvalidArgument, "named vector %q has %d numbers; this server allows at most %d", name, len(dv.GetValues()), max)
		}
		enc, err := engine.EncodeNamed(name, dv.GetValues())
		if err != nil {
			return nil, toStatus(err)
		}
		md[engine.NamedPrefix+name] = enc
	}
	var sparse string
	if sv := v.GetSparse(); sv != nil {
		if sparse, err = engine.EncodeSparse(sv.GetIndices(), sv.GetValues()); err != nil {
			return nil, toStatus(err)
		}
	}
	return engine.WithText(md, v.GetText(), sparse), nil
}

// withText fills v's text, sparse and named vectors from its stored
// metadata.
func withText(v *pb.Vector, md map[string]string) *pb.Vector {
	for k, enc := range md {
		if name, ok := strings.CutPrefix(k, engine.NamedPrefix); ok {
			if vals, ok := engine.DecodeNamed(enc); ok {
				if v.NamedVectors == nil {
					v.NamedVectors = map[string]*pb.DenseVector{}
				}
				v.NamedVectors[name] = &pb.DenseVector{Values: vals}
			}
		}
	}
	v.Text = md[engine.TextKey]
	if s, ok := md[engine.SparseKey]; ok {
		idx, vals := engine.DecodeSparse(s)
		v.Sparse = &pb.SparseVector{Indices: idx, Values: vals}
	}
	return v
}

// ownedBy reports whether a stored vector's metadata says it belongs to
// the API id with this owner, as opposed to a different id that hashes
// to the same number.
func ownedBy(md map[string]string, owner string) bool { return md[engine.IDKey] == owner }

func (s *Server) CreateTenant(ctx context.Context, req *pb.CreateTenantRequest) (*pb.CreateTenantResponse, error) {
	if err := s.allow(ctx, req.GetTenantId(), true); err != nil {
		return nil, err
	}
	if req.GetTenantId() == "" {
		return nil, status.Error(codes.InvalidArgument, "tenant_id is required")
	}
	if s.cluster != nil {
		return s.cluster.CreateTenant(forward(ctx), req)
	}
	metricName := ""
	if req.GetMetric() != pb.DistanceMetric_DISTANCE_METRIC_UNSPECIFIED {
		var ok bool
		metricName, ok = metricNames[req.GetMetric()]
		if !ok {
			return nil, status.Error(codes.InvalidArgument, "unknown distance metric")
		}
	}
	q := req.GetQuota()
	err := s.store.CreateTenantWithIndex(req.GetTenantId(), engine.Quota{
		MaxVectors: q.GetMaxVectors(),
		MaxQPS:     q.GetMaxQps(),
	}, engine.IndexSpec{Dim: int(req.GetDim()), Metric: metricName, Index: req.GetIndex(), Fsync: req.GetFsync()})
	if err != nil {
		return nil, toStatus(err)
	}
	return &pb.CreateTenantResponse{}, nil
}

func (s *Server) Insert(ctx context.Context, req *pb.InsertRequest) (*pb.InsertResponse, error) {
	if err := s.allow(ctx, req.GetVector().GetTenantId(), false); err != nil {
		return nil, err
	}
	v := req.GetVector()
	if v == nil {
		return nil, status.Error(codes.InvalidArgument, "vector is required")
	}
	if s.routed(v.GetTenantId()) {
		return s.cluster.Insert(forward(ctx), req)
	}
	id, owner, err := parseID(v.GetId())
	if err != nil {
		return nil, err
	}
	md, err := s.writeVectorMeta(v, owner)
	if err != nil {
		return nil, err
	}
	if err := s.localWrite(ctx, v.GetTenantId(), func() error {
		return toStatus(s.store.InsertIfSequence(v.GetTenantId(), id, v.GetValues(), md, req.IfSequence))
	}); err != nil {
		return nil, err
	}
	return &pb.InsertResponse{Id: v.GetId()}, nil
}

// BatchUpsert groups the request's vectors by tenant (tenant_id is set per
// vector on the wire, so one request can mix tenants) and writes each group
// as one durable batch: one fsync per tenant instead of one per vector. A
// bulk load into a single tenant gets the full benefit. Every tenant is
// checked before any is written (see engine.Store.InsertBatches).
func (s *Server) BatchUpsert(ctx context.Context, req *pb.BatchUpsertRequest) (*pb.BatchUpsertResponse, error) {
	if t := req.GetTenantId(); t != "" {
		for _, v := range req.GetVectors() {
			if v.GetTenantId() == "" {
				v.TenantId = t
			}
		}
	}
	byTenant := make(map[string][]engine.InsertItem)
	var tenantOrder []string
	var routed []*pb.Vector
	routedAllowed := map[string]bool{}
	for _, v := range req.GetVectors() {
		id, owner, err := parseID(v.GetId())
		if err != nil {
			return nil, err
		}
		tenantID := v.GetTenantId()
		if s.routed(tenantID) {
			if !routedAllowed[tenantID] {
				if err := s.allow(ctx, tenantID, false); err != nil {
					return nil, err
				}
				routedAllowed[tenantID] = true
			}
			routed = append(routed, v)
			continue
		}
		if _, ok := byTenant[tenantID]; !ok {
			if err := s.allow(ctx, tenantID, false); err != nil {
				return nil, err
			}
			tenantOrder = append(tenantOrder, tenantID)
		}
		md, err := s.writeVectorMeta(v, owner)
		if err != nil {
			return nil, err
		}
		byTenant[tenantID] = append(byTenant[tenantID], engine.InsertItem{
			ID:       id,
			Vector:   v.GetValues(),
			Metadata: md,
		})
	}

	if len(routed) > 0 && len(byTenant) == 0 {
		return s.cluster.BatchUpsert(forward(ctx), &pb.BatchUpsertRequest{Vectors: routed})
	}

	batches := make([]engine.TenantBatch, len(tenantOrder))
	var n int64
	for i, tenantID := range tenantOrder {
		batches[i] = engine.TenantBatch{TenantID: tenantID, Items: byTenant[tenantID]}
		n += int64(len(byTenant[tenantID]))
	}
	if s.cluster != nil {
		// In name order, so two batches over the same shards can't each
		// hold one and wait on the other while a handover waits on both.
		slices.SortFunc(batches, func(a, b engine.TenantBatch) int { return strings.Compare(a.TenantID, b.TenantID) })
		var dones []func()
		release := func() {
			for _, d := range dones {
				d()
			}
		}
		for _, b := range batches {
			done, err := s.cluster.BeforeWrite(ctx, b.TenantID)
			if err != nil {
				release()
				return nil, writeoutcome.NotStarted(err)
			}
			dones = append(dones, done)
		}
		if err := s.store.InsertBatches(batches); err != nil {
			release()
			st := toStatus(err)
			// These errors come from InsertBatches' admission pass,
			// before it attempts any tenant's writes.
			if errors.Is(err, engine.ErrRateLimited) || errors.Is(err, engine.ErrQuotaExceeded) ||
				errors.Is(err, engine.ErrBatchTooLarge) {
				st = writeoutcome.NotStarted(st)
			}
			return nil, st
		}
		for _, b := range batches {
			if err := s.cluster.AfterWrite(ctx, b.TenantID); err != nil {
				release()
				return nil, err
			}
		}
		release()
	} else if err := s.store.InsertBatches(batches); err != nil {
		return nil, toStatus(err)
	}
	if len(routed) > 0 {
		if _, err := s.cluster.BatchUpsert(forward(ctx), &pb.BatchUpsertRequest{Vectors: routed}); err != nil {
			return nil, writeoutcome.AfterLocalBatch(err, int(n), len(routed))
		}
		n += int64(len(routed))
	}
	return &pb.BatchUpsertResponse{Upserted: n}, nil
}

func (s *Server) Delete(ctx context.Context, req *pb.DeleteRequest) (*pb.DeleteResponse, error) {
	if err := s.allow(ctx, req.GetTenantId(), false); err != nil {
		return nil, err
	}
	if s.routed(req.GetTenantId()) {
		return s.cluster.Delete(forward(ctx), req)
	}
	id, owner, err := parseID(req.GetId())
	if err != nil {
		return nil, err
	}
	var deleted bool
	if err := s.localWrite(ctx, req.GetTenantId(), func() error {
		// A vector here that belongs to a different id isn't this one.
		if _, md, err := s.store.Get(req.GetTenantId(), id); err == nil && !ownedBy(md, owner) {
			return nil
		}
		var err error
		deleted, err = s.store.DeleteIfPresent(req.GetTenantId(), id)
		return toStatus(err)
	}); err != nil {
		return nil, err
	}
	return &pb.DeleteResponse{Deleted: deleted}, nil
}

// toFilters converts filters; engine.FilterOp and pb.FilterOp number
// their ops the same way.
func toFilters(in []*pb.MetadataFilter) []engine.Filter {
	filters := make([]engine.Filter, len(in))
	for i, f := range in {
		filters[i] = engine.Filter{Key: f.GetKey(), Op: engine.FilterOp(f.GetOp()), Values: f.GetValues()}
		if len(f.GetValues()) == 0 && f.GetOp() != pb.FilterOp_FILTER_OP_EXISTS {
			filters[i].Values = []string{f.GetValue()}
		}
	}
	return filters
}

func (s *Server) DeleteByFilter(ctx context.Context, req *pb.DeleteByFilterRequest) (*pb.DeleteByFilterResponse, error) {
	if err := s.allow(ctx, req.GetTenantId(), false); err != nil {
		return nil, err
	}
	if s.routed(req.GetTenantId()) {
		return s.cluster.DeleteByFilter(forward(ctx), req)
	}
	var n int
	if err := s.localWrite(ctx, req.GetTenantId(), func() (err error) {
		n, err = s.store.DeleteMatching(req.GetTenantId(), toFilters(req.GetFilters()))
		return toStatus(err)
	}); err != nil {
		return nil, err
	}
	return &pb.DeleteByFilterResponse{Deleted: int64(n)}, nil
}

type searchSlot struct {
	tenant string
	tier   int
}

// Classify expensive local work before entering the search engine.
// Admission limits this work independently of light searches.
func expensiveSearch(req *pb.SearchRequest) bool {
	return req.GetEfSearch() > 128 || req.GetTopK() > 32 ||
		strings.TrimSpace(req.GetTextQuery()) != "" || len(req.GetSparseQuery().GetIndices()) > 0
}

func (s *Server) admitHeavySearch(ctx context.Context) (func(), error) {
	select {
	case s.heavyPending <- struct{}{}:
	default:
		return nil, status.Error(codes.ResourceExhausted, "expensive search queue is full")
	}
	defer func() { <-s.heavyPending }()

	timer := time.NewTimer(time.Second)
	defer timer.Stop()
	select {
	case s.heavyActive <- struct{}{}:
		if err := ctx.Err(); err != nil {
			<-s.heavyActive
			return nil, status.FromContextError(err).Err()
		}
		return func() { <-s.heavyActive }, nil
	case <-ctx.Done():
		return nil, status.FromContextError(ctx.Err()).Err()
	case <-timer.C:
		return nil, status.Error(codes.ResourceExhausted, "expensive search queue wait exceeded one second")
	}
}

// searchWait is how long a local search waits for a slot. Expensive
// searches wait as long in their own queue.
const searchWait = time.Second

// admitSearch bounds local execution and routed fan-out independently.
// A local search waits up to searchWait for a slot: a cluster sends a
// node one search per shard it holds, so a burst of client searches can
// briefly fill a tenant's slots. A routed search is refused at once, so
// routed calls never wait on each other.
func (s *Server) admitSearch(ctx context.Context, tenant string, routed bool) (func(), error) {
	if tenant == "" {
		tenant = engine.DefaultTenant
	}
	tier := 0
	if routed {
		tier = 1
	} else if s.cluster != nil {
		if parent, ok := s.cluster.ShardOf(tenant); ok {
			tenant = parent
		}
	}
	slot := searchSlot{tenant, tier}
	var timer *time.Timer
	for {
		s.searchMu.Lock()
		if s.searchActive[tier] < maxConcurrentSearches && s.searchByTenant[slot] < 32 {
			break // still holding searchMu
		}
		if routed {
			s.searchMu.Unlock()
			return nil, status.Error(codes.ResourceExhausted, "too many concurrent searches")
		}
		if s.searchFreed == nil {
			s.searchFreed = make(chan struct{})
		}
		freed := s.searchFreed
		s.searchMu.Unlock()
		if timer == nil {
			timer = time.NewTimer(searchWait)
			defer timer.Stop()
		}
		select {
		case <-freed:
		case <-ctx.Done():
			return nil, status.FromContextError(ctx.Err()).Err()
		case <-timer.C:
			return nil, status.Error(codes.ResourceExhausted, "too many concurrent searches")
		}
	}
	if s.searchByTenant == nil {
		s.searchByTenant = make(map[searchSlot]int)
	}
	s.searchActive[tier]++
	s.searchByTenant[slot]++
	s.searchMu.Unlock()
	return func() {
		s.searchMu.Lock()
		defer s.searchMu.Unlock()
		s.searchActive[tier]--
		s.searchByTenant[slot]--
		if s.searchFreed != nil {
			close(s.searchFreed)
			s.searchFreed = nil
		}
		if s.searchByTenant[slot] == 0 {
			delete(s.searchByTenant, slot)
		}
	}, nil
}

func validateSearch(req *pb.SearchRequest) error {
	if req.GetTextStatsOnly() {
		return nil
	}
	topK := int(req.GetTopK())
	if topK <= 0 || topK > MaxTopK {
		return status.Errorf(codes.InvalidArgument, "top_k must be between 1 and %d", MaxTopK)
	}
	ef := int(req.GetEfSearch())
	if ef < 0 || ef > MaxEf {
		return status.Errorf(codes.InvalidArgument, "ef_search must be between 0 (server default) and %d", MaxEf)
	}

	if metric := req.GetMetric(); metric != pb.DistanceMetric_DISTANCE_METRIC_UNSPECIFIED && metricNames[metric] == "" {
		return status.Error(codes.InvalidArgument, "unknown distance metric")
	}
	for _, x := range req.GetQuery() {
		if math.IsInf(float64(x), 0) || math.IsNaN(float64(x)) {
			return toStatus(hnsw.ErrNonFiniteVector)
		}
	}
	if sparse := req.GetSparseQuery(); sparse != nil {
		if err := engine.ValidateSparse(sparse.GetIndices(), sparse.GetValues()); err != nil {
			return toStatus(err)
		}
	}
	if len(req.GetQuery()) == 0 && strings.TrimSpace(req.GetTextQuery()) == "" && len(req.GetSparseQuery().GetIndices()) == 0 {
		return status.Error(codes.InvalidArgument, "a search needs a query vector, a text_query or a sparse_query")
	}

	return nil
}

func (s *Server) Search(ctx context.Context, req *pb.SearchRequest) (*pb.SearchResponse, error) {
	if req.GetGroupBy() != "" {
		return s.searchGroups(ctx, req) // its inner Search does the checks
	}
	if err := s.allow(ctx, req.GetTenantId(), false); err != nil {
		return nil, err
	}
	if req.MaxScore != nil && math.IsNaN(float64(req.GetMaxScore())) {
		return nil, status.Error(codes.InvalidArgument, "max_score must be a number")
	}
	if err := validateSearch(req); err != nil {
		return nil, err
	}
	routed := s.routed(req.GetTenantId())
	if !routed && expensiveSearch(req) {
		releaseHeavy, err := s.admitHeavySearch(ctx)
		if err != nil {
			return nil, err
		}
		defer releaseHeavy()
	}
	releaseSearch, err := s.admitSearch(ctx, req.GetTenantId(), routed)
	if err != nil {
		return nil, err
	}
	defer releaseSearch()
	if routed {
		return s.cluster.Search(forward(ctx), req)
	}
	done, err := s.localRead(ctx, req.GetTenantId())
	if err != nil {
		return nil, err
	}
	defer done()
	if req.GetTextStatsOnly() {
		st, err := s.store.TextStats(req.GetTenantId(), req.GetTextQuery())
		if err != nil {
			return nil, toStatus(err)
		}
		return &pb.SearchResponse{TextStats: &pb.TextStats{Docs: st.Docs, Words: st.Words, DocFreq: st.DocFreq}}, nil
	}
	// HNSW bakes its metric into which neighbors get linked, so a search
	// can't switch metrics the way a brute-force scan could. A request
	// naming a different one is refused rather than silently ignored.
	if want := req.GetMetric(); want != pb.DistanceMetric_DISTANCE_METRIC_UNSPECIFIED {
		spec, err := s.store.IndexOf(req.GetTenantId())
		if err != nil {
			return nil, toStatus(err)
		}
		if metricNames[want] != spec.Metric {
			return nil, status.Errorf(codes.InvalidArgument,
				"tenant's index was built with metric %s; search cannot use a different one", spec.Metric)
		}
	}

	results, err := s.searchParts(ctx, req, int(req.GetTopK()), int(req.GetEfSearch()))
	if err != nil {
		return nil, err
	}

	for i, r := range results {
		if req.MaxScore != nil && r.Distance > req.GetMaxScore() {
			results = results[:i] // results are sorted by distance
			break
		}
	}
	var stored []engine.Stored
	if name := req.GetVectorName(); name != "" && req.GetWithVectors() {
		stored = make([]engine.Stored, len(results)) // the named vectors, from metadata
		for i, r := range results {
			stored[i].Vector, stored[i].Found = engine.DecodeNamed(r.Metadata[engine.NamedPrefix+name])
		}
	} else if req.GetWithVectors() && len(results) > 0 {
		ids := make([]uint64, len(results))
		for i, r := range results {
			ids[i] = r.ID
		}
		// The search paid for these reads.
		if stored, err = s.store.GetMany(req.GetTenantId(), ids, false); err != nil {
			return nil, toStatus(err)
		}
	}
	matches := make([]*pb.ScoredVector, 0, len(results))
	for i, r := range results {
		id, md := engine.ExternalID(r.ID, r.Metadata)
		m := &pb.ScoredVector{Id: id, Score: r.Distance, Metadata: md}
		if stored != nil {
			if !stored[i].Found {
				continue // deleted since the search found it
			}
			m.Values = stored[i].Vector
		}
		matches = append(matches, m)
	}
	return &pb.SearchResponse{Matches: matches}, nil
}

// MaxGroupSize caps a group's matches.
const MaxGroupSize = 100

// searchGroups runs req without group_by for more candidates, then groups
// them. It wraps the whole search, local or across shards, so grouping
// happens once on the merged list.
// Known limit: candidates are capped at MaxTopK, so when a few groups
// hold most matches fewer than top_k groups can come back.
func (s *Server) searchGroups(ctx context.Context, req *pb.SearchRequest) (*pb.SearchResponse, error) {
	topK, size := int(req.GetTopK()), int(req.GetGroupSize())
	if size == 0 {
		size = 1
	}
	if size < 0 || size > MaxGroupSize {
		return nil, status.Errorf(codes.InvalidArgument, "group_size must be between 1 and %d", MaxGroupSize)
	}
	if topK <= 0 || topK > MaxTopK {
		return nil, status.Errorf(codes.InvalidArgument, "top_k must be between 1 and %d", MaxTopK)
	}
	inner := proto.Clone(req).(*pb.SearchRequest)
	inner.GroupBy, inner.GroupSize = "", 0
	inner.TopK = int32(min(MaxTopK, max(4*topK*size, 50)))
	resp, err := s.Search(ctx, inner)
	if err != nil {
		return nil, err
	}
	return &pb.SearchResponse{Groups: group(resp.GetMatches(), req.GetGroupBy(), topK, size)}, nil
}

// group buckets matches, sorted best first, by their value of key.
func group(matches []*pb.ScoredVector, key string, topK, size int) []*pb.Group {
	var out []*pb.Group
	byKey := map[string]*pb.Group{}
	for _, m := range matches {
		v, ok := m.GetMetadata()[key]
		if !ok {
			continue
		}
		kind, text, items := engine.Decode(v)
		if kind != engine.KindList {
			items = []string{text}
		}
		for _, k := range items {
			g := byKey[k]
			if g == nil {
				if len(out) == topK {
					continue
				}
				g = &pb.Group{Key: k}
				byKey[k] = g
				out = append(out, g)
			}
			if len(g.Matches) < size {
				g.Matches = append(g.Matches, m)
			}
		}
	}
	return out
}

// rrfK is reciprocal rank fusion's constant: a match ranked r-th (from 1)
// in a list adds 1/(rrfK+r). 60 is the value from the paper that
// introduced it and what most systems use.
const rrfK = 60

// searchParts runs each kind of query req has (dense, text, sparse). One
// kind's results are returned as they are; with several, each fetches
// more candidates than topK and their rankings are fused with reciprocal
// rank fusion, scored as minus the fused score. A hybrid search counts as
// one request against the rate limit.
func (s *Server) searchParts(ctx context.Context, req *pb.SearchRequest, topK, ef int) ([]engine.Result, error) {
	tenant := req.GetTenantId()
	dense := len(req.GetQuery()) > 0
	text := strings.TrimSpace(req.GetTextQuery()) != ""
	sq := req.GetSparseQuery()
	sparse := len(sq.GetIndices()) > 0
	parts := 0
	for _, on := range []bool{dense, text, sparse} {
		if on {
			parts++
		}
	}
	k := topK
	if parts > 1 {
		k = min(MaxTopK, max(4*topK, 50))
	}
	filters := toFilters(req.GetFilters())
	var lists [][]engine.Result
	charge := true
	if dense {
		search := s.store.SearchContext
		if name := req.GetVectorName(); name != "" {
			search = func(ctx context.Context, tenant string, q []float32, k, ef int, f []engine.Filter) ([]engine.Result, error) {
				return s.store.SearchNamedContext(ctx, tenant, name, q, k, ef, f)
			}
		}
		r, err := search(ctx, tenant, req.GetQuery(), k, ef, filters)
		if err != nil {
			return nil, toStatus(err)
		}
		lists, charge = append(lists, r), false
	}
	if text {
		var stats *engine.TextStats
		if st := req.GetTextStats(); st != nil {
			stats = &engine.TextStats{Docs: st.GetDocs(), Words: st.GetWords(), DocFreq: st.GetDocFreq()}
		}
		r, err := s.store.SearchText(tenant, req.GetTextQuery(), k, filters, charge, stats)
		if err != nil {
			return nil, toStatus(err)
		}
		lists, charge = append(lists, r), false
	}
	if sparse {
		r, err := s.store.SearchSparse(tenant, sq.GetIndices(), sq.GetValues(), k, filters, charge)
		if err != nil {
			return nil, toStatus(err)
		}
		lists = append(lists, r)
	}
	if len(lists) == 1 {
		return lists[0], nil
	}
	return fuse(lists, topK), nil
}

// fuse merges rankings by reciprocal rank fusion.
func fuse(lists [][]engine.Result, topK int) []engine.Result {
	score := map[uint64]float64{}
	first := map[uint64]engine.Result{}
	for _, list := range lists {
		for rank, r := range list {
			score[r.ID] += 1 / float64(rrfK+rank+1)
			if _, ok := first[r.ID]; !ok {
				first[r.ID] = r
			}
		}
	}
	out := make([]engine.Result, 0, len(score))
	for id, sc := range score {
		r := first[id]
		r.Distance = float32(-sc)
		out = append(out, r)
	}
	slices.SortFunc(out, func(a, b engine.Result) int {
		if a.Distance != b.Distance {
			if a.Distance < b.Distance {
				return -1
			}
			return 1
		}
		if a.ID < b.ID {
			return -1
		}
		if a.ID > b.ID {
			return 1
		}
		return 0
	})
	if len(out) > topK {
		out = out[:topK]
	}
	return out
}

// MaxSearchBatch caps SearchBatch's searches, MaxGetBatch GetBatch's ids.
const (
	MaxSearchBatch = 100
	MaxGetBatch    = 1000
)

// SearchBatch runs each search as Search would, several at once. Any
// failing search fails the call, naming which one.
func (s *Server) SearchBatch(ctx context.Context, req *pb.SearchBatchRequest) (*pb.SearchBatchResponse, error) {
	n := len(req.GetSearches())
	if n > MaxSearchBatch {
		return nil, status.Errorf(codes.InvalidArgument, "at most %d searches per batch, got %d", MaxSearchBatch, n)
	}
	results := make([]*pb.SearchResponse, n)
	err := each(ctx, n, func(ctx context.Context, i int) error {
		resp, err := s.Search(ctx, req.GetSearches()[i])
		if err != nil {
			st, _ := status.FromError(err)
			return status.Errorf(st.Code(), "search %d: %s", i, st.Message())
		}
		results[i] = resp
		return nil
	})
	if err != nil {
		return nil, err
	}
	return &pb.SearchBatchResponse{Results: results}, nil
}

// GetBatch reads up to MaxGetBatch ids from one tenant. Each id counts as
// one request against the tenant's rate limit.
func (s *Server) GetBatch(ctx context.Context, req *pb.GetBatchRequest) (*pb.GetBatchResponse, error) {
	tenant := req.GetTenantId()
	if err := s.allow(ctx, tenant, false); err != nil {
		return nil, err
	}
	keys := req.GetIds()
	if len(keys) > MaxGetBatch {
		return nil, status.Errorf(codes.InvalidArgument, "at most %d ids per batch, got %d", MaxGetBatch, len(keys))
	}
	found := make([]*pb.Vector, len(keys))
	if s.routed(tenant) {
		fwd := forward(ctx)
		err := each(fwd, len(keys), func(ctx context.Context, i int) error {
			resp, err := s.cluster.Get(ctx, &pb.GetRequest{Id: keys[i], TenantId: tenant})
			if status.Code(err) == codes.NotFound {
				return nil
			}
			found[i] = resp.GetVector()
			return err
		})
		if err != nil {
			return nil, err
		}
		return getBatchResponse(keys, found), nil
	}
	done, err := s.localRead(ctx, tenant)
	if err != nil {
		return nil, err
	}
	defer done()
	ids := make([]uint64, len(keys))
	owners := make([]string, len(keys))
	for i, k := range keys {
		var err error
		if ids[i], owners[i], err = parseID(k); err != nil {
			return nil, err
		}
	}
	stored, err := s.store.GetMany(tenant, ids, true)
	if err != nil {
		return nil, toStatus(err)
	}
	for i, st := range stored {
		if !st.Found || !ownedBy(st.Metadata, owners[i]) {
			continue
		}
		_, md := engine.ExternalID(ids[i], st.Metadata)
		found[i] = withText(&pb.Vector{Id: keys[i], Values: st.Vector, Metadata: md, TenantId: tenant}, st.Metadata)
	}
	return getBatchResponse(keys, found), nil
}

func getBatchResponse(keys []string, found []*pb.Vector) *pb.GetBatchResponse {
	resp := &pb.GetBatchResponse{}
	for i, v := range found {
		if v == nil {
			resp.Missing = append(resp.Missing, keys[i])
		} else {
			resp.Vectors = append(resp.Vectors, v)
		}
	}
	return resp
}

// each runs fn(0..n-1), at most batchWorkers at once, and returns the
// first error; the others' contexts are cancelled then.
func each(ctx context.Context, n int, fn func(ctx context.Context, i int) error) error {
	ctx, cancel := context.WithCancelCause(ctx)
	defer cancel(nil)
	sem := make(chan struct{}, batchWorkers)
	var wg sync.WaitGroup
	for i := range n {
		sem <- struct{}{}
		if ctx.Err() != nil {
			<-sem
			break
		}
		wg.Add(1)
		go func() {
			defer func() { <-sem; wg.Done() }()
			if err := fn(ctx, i); err != nil {
				cancel(err)
			}
		}()
	}
	wg.Wait()
	if err := context.Cause(ctx); err != nil && ctx.Err() != nil {
		return err
	}
	return nil
}

// batchWorkers bounds how many of a batch's searches or cluster reads run
// at once.
const batchWorkers = 8

func (s *Server) Get(ctx context.Context, req *pb.GetRequest) (*pb.GetResponse, error) {
	if err := s.allow(ctx, req.GetTenantId(), false); err != nil {
		return nil, err
	}
	if s.routed(req.GetTenantId()) {
		return s.cluster.Get(forward(ctx), req)
	}
	done, err := s.localRead(ctx, req.GetTenantId())
	if err != nil {
		return nil, err
	}
	defer done()
	id, owner, err := parseID(req.GetId())
	if err != nil {
		return nil, err
	}
	v, md, seq, err := s.store.GetWithSequence(req.GetTenantId(), id)
	if err != nil {
		return nil, toStatus(err)
	}
	if !ownedBy(md, owner) {
		return nil, toStatus(engine.ErrNotFound)
	}
	_, public := engine.ExternalID(id, md)
	return &pb.GetResponse{Sequence: seq, Vector: withText(&pb.Vector{
		Id: req.GetId(), Values: v, Metadata: public, TenantId: req.GetTenantId(),
	}, md)}, nil
}

// MaxPageSize caps List's page_size.
const MaxPageSize = 1000

func (s *Server) List(ctx context.Context, req *pb.ListRequest) (*pb.ListResponse, error) {
	if err := s.allow(ctx, req.GetTenantId(), false); err != nil {
		return nil, err
	}
	if s.routed(req.GetTenantId()) {
		return s.cluster.List(forward(ctx), req)
	}
	done, err := s.localRead(ctx, req.GetTenantId())
	if err != nil {
		return nil, err
	}
	defer done()
	size := int(req.GetPageSize())
	if size < 0 || size > MaxPageSize {
		return nil, status.Errorf(codes.InvalidArgument, "page_size must be between 0 (default 100) and %d", MaxPageSize)
	}
	if size == 0 {
		size = 100
	}
	var start uint64
	if tok := req.GetPageToken(); tok != "" {
		var err error
		if start, err = strconv.ParseUint(tok, 10, 64); err != nil {
			return nil, status.Error(codes.InvalidArgument, "bad page_token")
		}
	}
	ids, more, err := s.store.ListMatching(req.GetTenantId(), start, size, toFilters(req.GetFilters()))
	if err != nil {
		return nil, toStatus(err)
	}
	resp := &pb.ListResponse{Ids: make([]string, len(ids))}
	for i, id := range ids {
		resp.Ids[i] = strconv.FormatUint(id, 10)
		if id >= 1<<63 { // may be a string id
			if _, md, err := s.store.Get(req.GetTenantId(), id); err == nil {
				resp.Ids[i], _ = engine.ExternalID(id, md)
			}
		}
	}
	if more {
		resp.NextPageToken = strconv.FormatUint(ids[len(ids)-1]+1, 10)
	}
	return resp, nil
}

func (s *Server) Count(ctx context.Context, req *pb.CountRequest) (*pb.CountResponse, error) {
	if err := s.allow(ctx, req.GetTenantId(), false); err != nil {
		return nil, err
	}
	if s.routed(req.GetTenantId()) {
		return s.cluster.Count(forward(ctx), req)
	}
	done, err := s.localRead(ctx, req.GetTenantId())
	if err != nil {
		return nil, err
	}
	defer done()
	st, err := s.store.Stats(req.GetTenantId())
	if err != nil {
		return nil, toStatus(err)
	}
	return &pb.CountResponse{Count: int64(st.VectorCount)}, nil
}

func (s *Server) UpdateMetadata(ctx context.Context, req *pb.UpdateMetadataRequest) (*pb.UpdateMetadataResponse, error) {
	if err := s.allow(ctx, req.GetTenantId(), false); err != nil {
		return nil, err
	}
	if s.routed(req.GetTenantId()) {
		return s.cluster.UpdateMetadata(forward(ctx), req)
	}
	id, owner, err := parseID(req.GetId())
	if err != nil {
		return nil, err
	}
	md, err := writeMeta(req.GetMetadata(), owner)
	if err != nil {
		return nil, err
	}
	if err := s.localWrite(ctx, req.GetTenantId(), func() error {
		err := s.store.UpdateMetadata(req.GetTenantId(), id, md)
		if errors.Is(err, engine.ErrIDCollision) {
			err = engine.ErrNotFound // the vector there is a different id's
		}
		return toStatus(err)
	}); err != nil {
		return nil, err
	}
	return &pb.UpdateMetadataResponse{}, nil
}

func (s *Server) DeleteTenant(ctx context.Context, req *pb.DeleteTenantRequest) (*pb.DeleteTenantResponse, error) {
	if err := s.allow(ctx, req.GetTenantId(), true); err != nil {
		return nil, err
	}
	if s.cluster != nil {
		if _, err := s.cluster.DeleteTenant(forward(ctx), req); err != nil {
			return nil, err
		}
	} else if err := s.store.DeleteTenant(req.GetTenantId()); err != nil {
		return nil, toStatus(err)
	}
	if s.keys != nil {
		if err := s.keys.DropTenant(req.GetTenantId()); err != nil {
			log.Printf("nucladbd: tenant %q deleted, but dropping it from API keys failed: %v", req.GetTenantId(), err)
			return nil, status.Error(codes.Internal, "tenant deleted, but updating its API keys failed; see the server log")
		}
	}
	return &pb.DeleteTenantResponse{}, nil
}

func (s *Server) SetQuota(ctx context.Context, req *pb.SetQuotaRequest) (*pb.SetQuotaResponse, error) {
	if err := s.allow(ctx, req.GetTenantId(), true); err != nil {
		return nil, err
	}
	if s.cluster != nil {
		return s.cluster.SetQuota(forward(ctx), req)
	}
	q := req.GetQuota()
	if err := s.store.SetQuota(req.GetTenantId(), engine.Quota{MaxVectors: q.GetMaxVectors(), MaxQPS: q.GetMaxQps()}); err != nil {
		return nil, toStatus(err)
	}
	return &pb.SetQuotaResponse{}, nil
}

func (s *Server) ListTenants(ctx context.Context, req *pb.ListTenantsRequest) (*pb.ListTenantsResponse, error) {
	if err := s.allow(ctx, "", true); err != nil {
		return nil, err
	}
	if s.cluster != nil {
		return s.cluster.ListTenants(forward(ctx), req)
	}
	all := s.store.AllStats()
	ids := make([]string, 0, len(all))
	for id := range all {
		ids = append(ids, id)
	}
	slices.Sort(ids)
	resp := &pb.ListTenantsResponse{}
	for _, id := range ids {
		st := all[id]
		resp.Tenants = append(resp.Tenants, &pb.TenantInfo{
			TenantId:    id,
			VectorCount: int64(st.VectorCount),
			Quota:       &pb.TenantQuota{MaxVectors: st.Quota.MaxVectors, MaxQps: st.Quota.MaxQPS},
			Dim:         int32(st.Index.Dim),
			Metric:      metricEnum(st.Index.Metric),
			Index:       st.Index.Index,
			OpenError:   st.OpenError,
			Fsync:       st.Index.Fsync,
		})
	}
	return resp, nil
}

// toStatus maps engine and store sentinel errors (wrapped or not) to gRPC
// codes. Anything unrecognized is an internal error.
// keysOn rejects key management on a server that doesn't require keys:
// any key it issued would protect nothing.
func (s *Server) keysOn() error {
	if s.keys == nil {
		return status.Error(codes.FailedPrecondition, "this server doesn't require API keys; start it with -api-keys or NUCLADB_API_KEY")
	}
	return nil
}

func keyInfo(is auth.Issued) *pb.APIKeyInfo {
	info := &pb.APIKeyInfo{Id: is.ID, Name: is.Name, Tenants: is.Tenants, Admin: is.Admin, CreatedUnix: is.Created.Unix()}
	if !is.Expires.IsZero() {
		info.ExpiresUnix = is.Expires.Unix()
	}
	return info
}

func (s *Server) CreateAPIKey(ctx context.Context, req *pb.CreateAPIKeyRequest) (*pb.CreateAPIKeyResponse, error) {
	if err := s.keysOn(); err != nil {
		return nil, err
	}
	if err := s.allow(ctx, "", true); err != nil {
		return nil, err
	}
	if req.GetTtlSeconds() < 0 || req.GetTtlSeconds() > int64(auth.MaxKeyTTL/time.Second) {
		return nil, status.Error(codes.InvalidArgument, "ttl_seconds must be between 0 (never expires) and 10 years")
	}
	key, is, err := s.keys.Issue(req.GetName(), req.GetTenants(), req.GetAdmin(), time.Duration(req.GetTtlSeconds())*time.Second)
	if err != nil {
		return nil, keyStoreStatus(err, codes.InvalidArgument)
	}
	expires := "never"
	if !is.Expires.IsZero() {
		expires = is.Expires.Format(time.RFC3339)
	}
	log.Printf("nucladbd: issued API key %s (name %q, tenants %v, admin %v, expires %s)", is.ID, is.Name, is.Tenants, is.Admin, expires)
	return &pb.CreateAPIKeyResponse{Key: key, Info: keyInfo(is)}, nil
}

func (s *Server) ListAPIKeys(ctx context.Context, req *pb.ListAPIKeysRequest) (*pb.ListAPIKeysResponse, error) {
	if err := s.keysOn(); err != nil {
		return nil, err
	}
	if err := s.allow(ctx, "", true); err != nil {
		return nil, err
	}
	resp := &pb.ListAPIKeysResponse{}
	for _, is := range s.keys.List() {
		resp.Keys = append(resp.Keys, keyInfo(is))
	}
	return resp, nil
}

func (s *Server) RevokeAPIKey(ctx context.Context, req *pb.RevokeAPIKeyRequest) (*pb.RevokeAPIKeyResponse, error) {
	if err := s.keysOn(); err != nil {
		return nil, err
	}
	if err := s.allow(ctx, "", true); err != nil {
		return nil, err
	}
	switch err := s.keys.Revoke(req.GetId()); {
	case errors.Is(err, auth.ErrUnknownKeyID):
		return nil, status.Error(codes.NotFound, err.Error())
	case err != nil:
		return nil, keyStoreStatus(err, codes.Internal)
	}
	log.Printf("nucladbd: revoked API key %s", req.GetId())
	return &pb.RevokeAPIKeyResponse{}, nil
}

// keyStoreStatus logs a failed save of the issued key list and hides its
// detail from the caller; other errors keep their message under code.
func keyStoreStatus(err error, code codes.Code) error {
	if errors.Is(err, auth.ErrSave) {
		log.Printf("nucladbd: %v", err)
		return status.Error(codes.Unavailable, "saving API keys failed; see the server log")
	}
	return status.Error(code, err.Error())
}

// plain is err's message without the Go package prefixes the engine
// packages put on their errors ("engine: ", "hnsw: "), which mean nothing
// to a caller.
func plain(err error) string {
	msg := err.Error()
	for _, p := range []string{"engine: ", "hnsw: ", "segment: ", "wal: "} {
		msg = strings.ReplaceAll(msg, p, "")
	}
	return msg
}

func toStatus(err error) error {
	if err == nil {
		return nil
	}
	if status.Code(err) != codes.Unknown {
		return err
	}
	switch {
	case errors.Is(err, context.Canceled):
		return status.Error(codes.Canceled, "request canceled")
	case errors.Is(err, context.DeadlineExceeded):
		return status.Error(codes.DeadlineExceeded, "request deadline exceeded")
	case errors.Is(err, engine.ErrTenantNotFound):
		return status.Error(codes.NotFound, plain(err))
	case errors.Is(err, engine.ErrTenantExists):
		return status.Error(codes.AlreadyExists, plain(err))
	case errors.Is(err, engine.ErrIDCollision):
		return status.Error(codes.AlreadyExists, plain(err)+"; store this item under a different id")
	case errors.Is(err, engine.ErrInvalidTenantID), errors.Is(err, engine.ErrInvalidQuota),
		errors.Is(err, hnsw.ErrDimensionMismatch),
		errors.Is(err, hnsw.ErrNonFiniteVector),
		errors.Is(err, engine.ErrZeroVector),
		errors.Is(err, engine.ErrDefaultTenant), errors.Is(err, engine.ErrBadFilter), errors.Is(err, engine.ErrBadSparse), errors.Is(err, engine.ErrBadNamedVector),
		errors.Is(err, engine.ErrBadIndexSpec), errors.Is(err, engine.ErrMetadataTooLarge), errors.Is(err, engine.ErrBadMetadata),
		errors.Is(err, engine.ErrBatchTooLarge):
		return status.Error(codes.InvalidArgument, plain(err))
	case errors.Is(err, engine.ErrSequenceChanged):
		return status.Error(codes.Aborted, plain(err))
	case errors.Is(err, engine.ErrQuotaExceeded):
		// Not ResourceExhausted: that means retry later, and a full
		// quota stays full until something is deleted or it's raised.
		return status.Error(codes.FailedPrecondition, plain(err))
	case errors.Is(err, engine.ErrRateLimited):
		return status.Error(codes.ResourceExhausted, plain(err))
	case errors.Is(err, engine.ErrNotFound), errors.Is(err, hnsw.ErrNotFound):
		return status.Error(codes.NotFound, plain(err))
	case errors.Is(err, engine.ErrCorrupt):
		// Already logged by the store when the open failed.
		return status.Error(codes.FailedPrecondition, plain(err)+"; see the durability docs for recovery")
	}
	log.Printf("nucladbd: internal error: %v", err)
	return status.Error(codes.Internal, "internal server error; the server log has the cause")
}
