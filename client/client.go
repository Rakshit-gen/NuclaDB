// Package client is the Go client for NuclaDB, over gRPC.
//
//	db, err := client.New("localhost:9090", client.WithTenant("docs"))
//	if err != nil { ... }
//	defer db.Close()
//	_, err = db.Upsert(ctx, []client.Vector{{ID: "1", Values: []float32{0.1, 0.2, 0.3}}})
//	matches, err := db.Search(ctx, []float32{0.1, 0.2, 0.3}, client.SearchOptions{TopK: 5})
//
// Metadata values are string, bool, any Go number, or []string, the same
// types REST takes as JSON. Errors match the sentinels in this package
// with errors.Is, such as ErrNotFound and ErrQuotaExceeded.
package client

import (
	"context"
	"crypto/tls"
	"fmt"
	"iter"
	"net"
	"strconv"
	"strings"

	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/metadata"
	"google.golang.org/grpc/status"

	"github.com/Rakshit-gen/nucladb/internal/engine"
	pb "github.com/Rakshit-gen/nucladb/proto/nucladbv1"
)

// Metadata maps keys to string, bool, number or []string values.
type Metadata map[string]any

// Sparse is a sparse vector: Values[i] is the weight at Indices[i].
type Sparse struct {
	Indices []uint32
	Values  []float32
}

// Vector is a record to store.
type Vector struct {
	ID       string
	Values   []float32
	Metadata Metadata
	// Text for keyword (BM25) search.
	Text   string
	Sparse *Sparse
	// Named holds more vectors under names, searched with
	// SearchOptions.VectorName.
	Named map[string][]float32
}

// Match is one search result. Score is a distance: lower is closer.
type Match struct {
	ID       string
	Score    float32
	Metadata Metadata
	// Values is set only with SearchOptions.WithVectors.
	Values []float32
}

// Group is one group of a grouped search.
type Group struct {
	Key     string
	Matches []Match
}

// Filter is one metadata condition; build it with Eq, In, Gte and the rest.
type Filter struct {
	key    string
	op     pb.FilterOp
	value  any
	values []any
}

func Eq(key string, value any) Filter {
	return Filter{key: key, op: pb.FilterOp_FILTER_OP_EQ, value: value}
}
func Ne(key string, value any) Filter {
	return Filter{key: key, op: pb.FilterOp_FILTER_OP_NE, value: value}
}
func Gt(key string, value any) Filter {
	return Filter{key: key, op: pb.FilterOp_FILTER_OP_GT, value: value}
}
func Gte(key string, value any) Filter {
	return Filter{key: key, op: pb.FilterOp_FILTER_OP_GTE, value: value}
}
func Lt(key string, value any) Filter {
	return Filter{key: key, op: pb.FilterOp_FILTER_OP_LT, value: value}
}
func Lte(key string, value any) Filter {
	return Filter{key: key, op: pb.FilterOp_FILTER_OP_LTE, value: value}
}

// In matches a value equal to any of values; on a list value, any item.
func In(key string, values ...any) Filter {
	return Filter{key: key, op: pb.FilterOp_FILTER_OP_IN, values: values}
}

// NotIn matches a missing key, or a value equal to none of values.
func NotIn(key string, values ...any) Filter {
	return Filter{key: key, op: pb.FilterOp_FILTER_OP_NOT_IN, values: values}
}

// Exists matches records that have key.
func Exists(key string) Filter { return Filter{key: key, op: pb.FilterOp_FILTER_OP_EXISTS} }

// SearchOptions are optional settings for Search. Zero values are the
// server's defaults.
type SearchOptions struct {
	TopK     int // default 10
	EfSearch int
	Filters  []Filter
	// MaxScore drops matches scoring above it.
	MaxScore *float32
	// WithVectors returns each match's stored vector.
	WithVectors bool
	// TextQuery ranks by BM25. With a query vector too, a hybrid search.
	TextQuery   string
	SparseQuery *Sparse
	// VectorName searches the named vectors of that name.
	VectorName string
}

// TenantOptions configure a new tenant. Zero values are the server's
// defaults.
type TenantOptions struct {
	Dim        int
	Metric     string // cosine, l2 or dot
	Index      string // hnsw, sq8 or pq
	Fsync      string // always or interval
	MaxVectors int64
	MaxQPS     float64
}

type Tenant struct {
	ID          string
	VectorCount int64
	Dim         int
	Metric      string
	Index       string
	Fsync       string
	MaxVectors  int64
	MaxQPS      float64
	// OpenError is why the tenant couldn't be opened, if it couldn't.
	OpenError string
}

type APIKey struct {
	ID          string
	Name        string
	Tenants     []string
	Admin       bool
	CreatedUnix int64
	ExpiresUnix int64 // 0: never
}

// Client talks to one NuclaDB server. It is safe for concurrent use.
type Client struct {
	conn      *grpc.ClientConn
	rpc       pb.NuclaDBClient
	tenant    string
	batchSize int
}

type options struct {
	tenant        string
	apiKey        string
	tls           *tls.Config
	allowInsecure bool
	batchSize     int
	dial          []grpc.DialOption
}

// Option configures New.
type Option func(*options)

// WithTenant sets the tenant every call uses; the server's default
// tenant otherwise.
func WithTenant(id string) Option { return func(o *options) { o.tenant = id } }

// WithAPIKey sends key as a Bearer token with every call.
func WithAPIKey(key string) Option { return func(o *options) { o.apiKey = key } }

// WithTLS connects over TLS. A zero tls.Config trusts the system's roots;
// set RootCAs to trust a private CA.
func WithTLS(cfg *tls.Config) Option { return func(o *options) { o.tls = cfg } }

// WithInsecureAPIKey allows an API key over plaintext to a host that
// isn't local. Anyone on the path can read it.
func WithInsecureAPIKey() Option { return func(o *options) { o.allowInsecure = true } }

// WithBatchSize sets the vectors per request in Upsert; default 100.
func WithBatchSize(n int) Option { return func(o *options) { o.batchSize = n } }

// WithDialOptions adds gRPC dial options.
func WithDialOptions(opts ...grpc.DialOption) Option {
	return func(o *options) { o.dial = append(o.dial, opts...) }
}

// New connects to the gRPC address addr, such as localhost:9090. It
// doesn't wait for the server: the first call does.
func New(addr string, opts ...Option) (*Client, error) {
	o := options{batchSize: 100}
	for _, opt := range opts {
		opt(&o)
	}
	creds := insecure.NewCredentials()
	if o.tls != nil {
		creds = credentials.NewTLS(o.tls)
	}
	dial := append([]grpc.DialOption{grpc.WithTransportCredentials(creds)}, o.dial...)
	if o.apiKey != "" {
		if o.tls == nil && !isLocal(addr) && !o.allowInsecure {
			return nil, fmt.Errorf("nucladb: refusing to send an API key to %s without TLS; anyone on the path could read it. Use WithTLS, or WithInsecureAPIKey on a network you trust", addr)
		}
		key := o.apiKey
		dial = append(dial, grpc.WithUnaryInterceptor(func(ctx context.Context, method string, req, reply any, cc *grpc.ClientConn, invoker grpc.UnaryInvoker, callOpts ...grpc.CallOption) error {
			return invoker(metadata.AppendToOutgoingContext(ctx, "authorization", "Bearer "+key), method, req, reply, cc, callOpts...)
		}))
	}
	conn, err := grpc.NewClient(addr, dial...)
	if err != nil {
		return nil, err
	}
	return &Client{conn: conn, rpc: pb.NewNuclaDBClient(conn), tenant: o.tenant, batchSize: max(1, o.batchSize)}, nil
}

func isLocal(addr string) bool {
	host, _, err := net.SplitHostPort(addr)
	if err != nil {
		host = addr
	}
	if host == "localhost" {
		return true
	}
	ip := net.ParseIP(host)
	return ip != nil && ip.IsLoopback()
}

func (c *Client) Close() error { return c.conn.Close() }

// Insert stores v, replacing any vector with the same ID.
func (c *Client) Insert(ctx context.Context, v Vector) error {
	pv, err := c.vector(v)
	if err != nil {
		return err
	}
	_, err = c.rpc.Insert(ctx, &pb.InsertRequest{Vector: pv})
	return wrap(err)
}

// Upsert inserts or replaces vectors, in batches, and returns how many it
// wrote. On an error, the batches before it were written.
func (c *Client) Upsert(ctx context.Context, vectors []Vector) (int64, error) {
	var n int64
	for batch := range chunks(vectors, c.batchSize) {
		req := &pb.BatchUpsertRequest{TenantId: c.tenant}
		for _, v := range batch {
			pv, err := c.vector(v)
			if err != nil {
				return n, err
			}
			req.Vectors = append(req.Vectors, pv)
		}
		resp, err := c.rpc.BatchUpsert(ctx, req)
		if err != nil {
			return n, wrap(err)
		}
		n += resp.Upserted
	}
	return n, nil
}

func chunks[T any](s []T, size int) iter.Seq[[]T] {
	return func(yield func([]T) bool) {
		for i := 0; i < len(s); i += size {
			if !yield(s[i:min(i+size, len(s))]) {
				return
			}
		}
	}
}

// Get returns the vector stored under id, or nil if there is none.
func (c *Client) Get(ctx context.Context, id string) (*Vector, error) {
	resp, err := c.rpc.Get(ctx, &pb.GetRequest{Id: id, TenantId: c.tenant})
	if err != nil {
		if status.Code(err) == codes.NotFound && !strings.Contains(status.Convert(err).Message(), "tenant") {
			return nil, nil
		}
		return nil, wrap(err)
	}
	v := fromProto(resp.Vector)
	return &v, nil
}

// GetMany returns the vectors stored under up to 1000 ids, by id. Ids
// that aren't stored are left out.
func (c *Client) GetMany(ctx context.Context, ids []string) (map[string]Vector, error) {
	resp, err := c.rpc.GetBatch(ctx, &pb.GetBatchRequest{Ids: ids, TenantId: c.tenant})
	if err != nil {
		return nil, wrap(err)
	}
	out := make(map[string]Vector, len(resp.Vectors))
	for _, pv := range resp.Vectors {
		out[pv.Id] = fromProto(pv)
	}
	return out, nil
}

// UpdateMetadata replaces id's metadata, keeping its text, sparse and
// named vectors.
func (c *Client) UpdateMetadata(ctx context.Context, id string, md Metadata) error {
	enc, err := encodeMeta(md)
	if err != nil {
		return err
	}
	_, err = c.rpc.UpdateMetadata(ctx, &pb.UpdateMetadataRequest{Id: id, Metadata: enc, TenantId: c.tenant})
	return wrap(err)
}

// Delete deletes id and reports whether it was stored.
func (c *Client) Delete(ctx context.Context, id string) (bool, error) {
	resp, err := c.rpc.Delete(ctx, &pb.DeleteRequest{Id: id, TenantId: c.tenant})
	if err != nil {
		return false, wrap(err)
	}
	return resp.Deleted, nil
}

// DeleteWhere deletes every vector matching all filters (at least one)
// and returns how many.
func (c *Client) DeleteWhere(ctx context.Context, filters ...Filter) (int64, error) {
	pf, err := protoFilters(filters)
	if err != nil {
		return 0, err
	}
	resp, err := c.rpc.DeleteByFilter(ctx, &pb.DeleteByFilterRequest{TenantId: c.tenant, Filters: pf})
	if err != nil {
		return 0, wrap(err)
	}
	return resp.Deleted, nil
}

// List yields every stored id, or with filters only the matching ones,
// fetching a page at a time. It stops at the first error, yielding it.
func (c *Client) List(ctx context.Context, filters ...Filter) iter.Seq2[string, error] {
	return func(yield func(string, error) bool) {
		pf, err := protoFilters(filters)
		if err != nil {
			yield("", err)
			return
		}
		req := &pb.ListRequest{TenantId: c.tenant, Filters: pf}
		for {
			resp, err := c.rpc.List(ctx, req)
			if err != nil {
				yield("", wrap(err))
				return
			}
			for _, id := range resp.Ids {
				if !yield(id, nil) {
					return
				}
			}
			if resp.NextPageToken == "" {
				return
			}
			req.PageToken = resp.NextPageToken
		}
	}
}

func (c *Client) Count(ctx context.Context) (int64, error) {
	resp, err := c.rpc.Count(ctx, &pb.CountRequest{TenantId: c.tenant})
	if err != nil {
		return 0, wrap(err)
	}
	return resp.Count, nil
}

// Search returns the nearest matches to query. query may be nil for a
// keyword or sparse search alone.
func (c *Client) Search(ctx context.Context, query []float32, opts SearchOptions) ([]Match, error) {
	req, err := c.searchRequest(query, opts)
	if err != nil {
		return nil, err
	}
	resp, err := c.rpc.Search(ctx, req)
	if err != nil {
		return nil, wrap(err)
	}
	return matches(resp.Matches), nil
}

// SearchGroups returns up to opts.TopK groups of matches sharing a value
// of the metadata key groupBy, each with up to groupSize matches.
func (c *Client) SearchGroups(ctx context.Context, query []float32, groupBy string, groupSize int, opts SearchOptions) ([]Group, error) {
	req, err := c.searchRequest(query, opts)
	if err != nil {
		return nil, err
	}
	req.GroupBy, req.GroupSize = groupBy, int32(groupSize)
	resp, err := c.rpc.Search(ctx, req)
	if err != nil {
		return nil, wrap(err)
	}
	out := make([]Group, len(resp.Groups))
	for i, g := range resp.Groups {
		out[i] = Group{Key: g.Key, Matches: matches(g.Matches)}
	}
	return out, nil
}

// BatchSearch is one search of SearchBatch.
type BatchSearch struct {
	Query []float32
	SearchOptions
}

// SearchBatch runs up to 100 searches in one call.
func (c *Client) SearchBatch(ctx context.Context, searches []BatchSearch) ([][]Match, error) {
	req := &pb.SearchBatchRequest{}
	for _, s := range searches {
		r, err := c.searchRequest(s.Query, s.SearchOptions)
		if err != nil {
			return nil, err
		}
		req.Searches = append(req.Searches, r)
	}
	resp, err := c.rpc.SearchBatch(ctx, req)
	if err != nil {
		return nil, wrap(err)
	}
	out := make([][]Match, len(resp.Results))
	for i, r := range resp.Results {
		out[i] = matches(r.Matches)
	}
	return out, nil
}

func (c *Client) searchRequest(query []float32, o SearchOptions) (*pb.SearchRequest, error) {
	pf, err := protoFilters(o.Filters)
	if err != nil {
		return nil, err
	}
	topK := o.TopK
	if topK == 0 {
		topK = 10
	}
	return &pb.SearchRequest{
		Query:       query,
		TopK:        int32(topK),
		EfSearch:    int32(o.EfSearch),
		Filters:     pf,
		TenantId:    c.tenant,
		TextQuery:   o.TextQuery,
		SparseQuery: o.SparseQuery.proto(),
		VectorName:  o.VectorName,
		MaxScore:    o.MaxScore,
		WithVectors: o.WithVectors,
	}, nil
}

var metrics = map[string]pb.DistanceMetric{
	"":       pb.DistanceMetric_DISTANCE_METRIC_UNSPECIFIED,
	"cosine": pb.DistanceMetric_DISTANCE_METRIC_COSINE,
	"l2":     pb.DistanceMetric_DISTANCE_METRIC_L2,
	"dot":    pb.DistanceMetric_DISTANCE_METRIC_DOT,
}

func (c *Client) CreateTenant(ctx context.Context, id string, o TenantOptions) error {
	m, ok := metrics[o.Metric]
	if !ok {
		return fmt.Errorf("%w: metric %q: use cosine, l2 or dot", ErrInvalidArgument, o.Metric)
	}
	_, err := c.rpc.CreateTenant(ctx, &pb.CreateTenantRequest{
		TenantId: id,
		Quota:    &pb.TenantQuota{MaxVectors: o.MaxVectors, MaxQps: o.MaxQPS},
		Dim:      int32(o.Dim),
		Metric:   m,
		Index:    o.Index,
		Fsync:    o.Fsync,
	})
	return wrap(err)
}

func (c *Client) ListTenants(ctx context.Context) ([]Tenant, error) {
	resp, err := c.rpc.ListTenants(ctx, &pb.ListTenantsRequest{})
	if err != nil {
		return nil, wrap(err)
	}
	out := make([]Tenant, len(resp.Tenants))
	for i, t := range resp.Tenants {
		out[i] = Tenant{
			ID:          t.TenantId,
			VectorCount: t.VectorCount,
			Dim:         int(t.Dim),
			Metric:      strings.ToLower(strings.TrimPrefix(t.Metric.String(), "DISTANCE_METRIC_")),
			Index:       t.Index,
			Fsync:       t.Fsync,
			MaxVectors:  t.GetQuota().GetMaxVectors(),
			MaxQPS:      t.GetQuota().GetMaxQps(),
			OpenError:   t.OpenError,
		}
	}
	return out, nil
}

func (c *Client) DeleteTenant(ctx context.Context, id string) error {
	_, err := c.rpc.DeleteTenant(ctx, &pb.DeleteTenantRequest{TenantId: id})
	return wrap(err)
}

// SetQuota sets a tenant's limits; 0 means no limit.
func (c *Client) SetQuota(ctx context.Context, id string, maxVectors int64, maxQPS float64) error {
	_, err := c.rpc.SetQuota(ctx, &pb.SetQuotaRequest{TenantId: id, Quota: &pb.TenantQuota{MaxVectors: maxVectors, MaxQps: maxQPS}})
	return wrap(err)
}

// CreateKey issues an API key (admin key needed). The key itself is
// returned only this once. No tenants and admin false is refused by the
// server.
func (c *Client) CreateKey(ctx context.Context, name string, tenants []string, admin bool, ttlSeconds int64) (string, APIKey, error) {
	resp, err := c.rpc.CreateAPIKey(ctx, &pb.CreateAPIKeyRequest{Name: name, Tenants: tenants, Admin: admin, TtlSeconds: ttlSeconds})
	if err != nil {
		return "", APIKey{}, wrap(err)
	}
	return resp.Key, apiKey(resp.Info), nil
}

func (c *Client) ListKeys(ctx context.Context) ([]APIKey, error) {
	resp, err := c.rpc.ListAPIKeys(ctx, &pb.ListAPIKeysRequest{})
	if err != nil {
		return nil, wrap(err)
	}
	out := make([]APIKey, len(resp.Keys))
	for i, k := range resp.Keys {
		out[i] = apiKey(k)
	}
	return out, nil
}

func (c *Client) RevokeKey(ctx context.Context, id string) error {
	_, err := c.rpc.RevokeAPIKey(ctx, &pb.RevokeAPIKeyRequest{Id: id})
	return wrap(err)
}

func apiKey(k *pb.APIKeyInfo) APIKey {
	return APIKey{ID: k.GetId(), Name: k.GetName(), Tenants: k.GetTenants(), Admin: k.GetAdmin(), CreatedUnix: k.GetCreatedUnix(), ExpiresUnix: k.GetExpiresUnix()}
}

func (s *Sparse) proto() *pb.SparseVector {
	if s == nil {
		return nil
	}
	return &pb.SparseVector{Indices: s.Indices, Values: s.Values}
}

func (c *Client) vector(v Vector) (*pb.Vector, error) {
	md, err := encodeMeta(v.Metadata)
	if err != nil {
		return nil, err
	}
	pv := &pb.Vector{Id: v.ID, Values: v.Values, Metadata: md, TenantId: c.tenant, Text: v.Text, Sparse: v.Sparse.proto()}
	if len(v.Named) > 0 {
		pv.NamedVectors = make(map[string]*pb.DenseVector, len(v.Named))
		for name, vals := range v.Named {
			pv.NamedVectors[name] = &pb.DenseVector{Values: vals}
		}
	}
	return pv, nil
}

func fromProto(pv *pb.Vector) Vector {
	v := Vector{ID: pv.Id, Values: pv.Values, Metadata: decodeMeta(pv.Metadata), Text: pv.Text}
	if s := pv.Sparse; s != nil && len(s.Indices) > 0 {
		v.Sparse = &Sparse{Indices: s.Indices, Values: s.Values}
	}
	if len(pv.NamedVectors) > 0 {
		v.Named = make(map[string][]float32, len(pv.NamedVectors))
		for name, d := range pv.NamedVectors {
			v.Named[name] = d.Values
		}
	}
	return v
}

func matches(ms []*pb.ScoredVector) []Match {
	out := make([]Match, len(ms))
	for i, m := range ms {
		out[i] = Match{ID: m.Id, Score: m.Score, Metadata: decodeMeta(m.Metadata), Values: m.Values}
	}
	return out
}

// number returns v as a float64 if it is a Go number.
func number(v any) (float64, bool) {
	switch x := v.(type) {
	case int:
		return float64(x), true
	case int8:
		return float64(x), true
	case int16:
		return float64(x), true
	case int32:
		return float64(x), true
	case int64:
		return float64(x), true
	case uint:
		return float64(x), true
	case uint8:
		return float64(x), true
	case uint16:
		return float64(x), true
	case uint32:
		return float64(x), true
	case uint64:
		return float64(x), true
	case float32:
		return float64(x), true
	case float64:
		return x, true
	}
	return 0, false
}

// Over gRPC a typed value travels as a string; see Vector.metadata in
// nucladb.proto. The server checks what it receives.
func encodeMeta(md Metadata) (map[string]string, error) {
	if len(md) == 0 {
		return nil, nil
	}
	out := make(map[string]string, len(md))
	for k, v := range md {
		switch x := v.(type) {
		case string:
			out[k] = x
		case bool:
			out[k] = engine.EncodeBool(x)
		case []string:
			out[k] = engine.EncodeList(x)
		default:
			f, ok := number(v)
			if !ok {
				return nil, fmt.Errorf("%w: metadata %q: %T isn't a string, bool, number or []string", ErrInvalidArgument, k, v)
			}
			out[k] = engine.EncodeNumber(f)
		}
	}
	return out, nil
}

// decodeMeta returns numbers as float64, like encoding/json.
func decodeMeta(md map[string]string) Metadata {
	out := make(Metadata, len(md))
	for k, v := range md {
		kind, text, items := engine.Decode(v)
		switch kind {
		case engine.KindNumber:
			if f, err := strconv.ParseFloat(text, 64); err == nil {
				out[k] = f
			} else {
				out[k] = text
			}
		case engine.KindBool:
			out[k] = text == "true"
		case engine.KindList:
			out[k] = items
		default:
			out[k] = text
		}
	}
	return out
}

// filterText is the text a filter compares: a number's canonical form.
func filterText(v any) string {
	switch x := v.(type) {
	case string:
		return x
	case bool:
		return fmt.Sprint(x)
	}
	if f, ok := number(v); ok {
		return engine.NumberText(f)
	}
	return fmt.Sprint(v)
}

func protoFilters(fs []Filter) ([]*pb.MetadataFilter, error) {
	out := make([]*pb.MetadataFilter, len(fs))
	for i, f := range fs {
		if f.key == "" {
			return nil, fmt.Errorf("%w: filter %d has no key; build filters with Eq, In, Gte and the rest", ErrInvalidArgument, i)
		}
		pf := &pb.MetadataFilter{Key: f.key, Op: f.op}
		if f.value != nil {
			pf.Value = filterText(f.value)
		}
		for _, v := range f.values {
			pf.Values = append(pf.Values, filterText(v))
		}
		out[i] = pf
	}
	return out, nil
}

// Error is a failed call. Match it against the sentinels with errors.Is,
// or read Code for the gRPC code.
type Error struct {
	Code    codes.Code
	Message string
	quota   bool
	status  *status.Status
}

func (e *Error) Error() string { return "nucladb: " + e.Message }

// Is matches an error with the same code; ErrQuotaExceeded matches only
// a full tenant.
func (e *Error) Is(target error) bool {
	t, ok := target.(*Error)
	if !ok || t.Code != e.Code {
		return false
	}
	return !t.quota || strings.Contains(e.Message, "quota")
}

// GRPCStatus lets status.FromError and status.Code read it.
func (e *Error) GRPCStatus() *status.Status {
	if e.status != nil {
		return e.status
	}
	return status.New(e.Code, e.Message)
}

var (
	// ErrInvalidArgument: a malformed request, such as a wrong vector
	// size or a bad filter.
	ErrInvalidArgument = &Error{Code: codes.InvalidArgument, Message: "invalid argument"}
	// ErrNotFound: no such tenant or key.
	ErrNotFound      = &Error{Code: codes.NotFound, Message: "not found"}
	ErrAlreadyExists = &Error{Code: codes.AlreadyExists, Message: "already exists"}
	// ErrUnauthenticated: no API key, or one the server doesn't know.
	ErrUnauthenticated = &Error{Code: codes.Unauthenticated, Message: "unauthenticated"}
	// ErrPermissionDenied: the key doesn't cover this tenant, or isn't an
	// admin key.
	ErrPermissionDenied = &Error{Code: codes.PermissionDenied, Message: "permission denied"}
	// ErrFailedPrecondition: the tenant can't take this request now;
	// retrying won't help.
	ErrFailedPrecondition = &Error{Code: codes.FailedPrecondition, Message: "failed precondition"}
	// ErrQuotaExceeded: the tenant is at its max vectors. It also matches
	// ErrFailedPrecondition.
	ErrQuotaExceeded = &Error{Code: codes.FailedPrecondition, Message: "quota exceeded", quota: true}
	// ErrRateLimited: the tenant is over its max QPS; retrying after a
	// moment works.
	ErrRateLimited = &Error{Code: codes.ResourceExhausted, Message: "rate limited"}
	// ErrUnavailable: the server can't be reached. A write may or may not
	// have been applied. Check the outcome before replaying a write.
	ErrUnavailable = &Error{Code: codes.Unavailable, Message: "unavailable"}
)

func wrap(err error) error {
	if err == nil {
		return nil
	}
	st, ok := status.FromError(err)
	if !ok {
		return err
	}
	return &Error{Code: st.Code(), Message: st.Message(), status: st}
}
