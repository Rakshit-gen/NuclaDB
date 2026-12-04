// Package gateway exposes the gRPC API over plain HTTP/JSON, so the
// database is curl-able and usable from a browser without a gRPC client.
// It's a thin hand-written translation layer rather than grpc-gateway,
// since grpc-gateway's code generation needs the full googleapis proto
// tree vendored in for five routes — not worth the dependency weight here.
package gateway

import (
	"cmp"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"strconv"
	"strings"

	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/proto"

	site "github.com/Rakshit-gen/nucladb/docs/site"
	"github.com/Rakshit-gen/nucladb/internal/api/writeoutcome"
	"github.com/Rakshit-gen/nucladb/internal/auth"
	"github.com/Rakshit-gen/nucladb/internal/engine"
	pb "github.com/Rakshit-gen/nucladb/proto/nucladbv1"
)

// Handler serves the REST facade over an in-process gRPC server
// implementation (internal/api/grpc.Server satisfies pb.NuclaDBServer).
type Handler struct {
	svc     pb.NuclaDBServer
	mux     *http.ServeMux
	maxBody int64
}

// New builds the REST handler, routing:
//
//	POST   /v1/tenants        -> CreateTenant
//	POST   /v1/vectors        -> Insert
//	POST   /v1/vectors:batch  -> BatchUpsert
//	DELETE /v1/vectors/{id}   -> Delete
//	POST   /v1/search         -> Search
//	POST   /v1/search:batch   -> SearchBatch
//	POST   /v1/vectors:get    -> GetBatch
//	GET    /v1/vectors/{id}   -> Get
//	PATCH  /v1/vectors/{id}   -> UpdateMetadata
//	GET    /v1/vectors        -> List (page_token, page_size query params)
//	GET    /v1/vectors:count  -> Count
//	POST   /v1/vectors:list   -> List with filters
//	POST   /v1/vectors:delete -> DeleteByFilter
//	GET    /v1/tenants        -> ListTenants
//	DELETE /v1/tenants/{id}   -> DeleteTenant
//	PUT    /v1/tenants/{id}/quota -> SetQuota
//	POST   /v1/keys           -> CreateAPIKey
//	GET    /v1/keys           -> ListAPIKeys
//	DELETE /v1/keys/{id}      -> RevokeAPIKey
//	GET    /docs              -> CLI documentation page (docs/site/index.html)
//
// Every route except tenant creation accepts an optional tenant_id (JSON
// body field, or a query parameter for GET and DELETE); omitting it uses the
// reserved default tenant. Request bodies over maxBodyBytes are refused
// with 413.
func New(svc pb.NuclaDBServer, maxBodyBytes int64) *Handler {
	h := &Handler{svc: svc, mux: http.NewServeMux(), maxBody: maxBodyBytes}
	h.mux.HandleFunc("POST /v1/tenants", h.createTenant)
	h.mux.HandleFunc("POST /v1/vectors", h.insert)
	h.mux.HandleFunc("POST /v1/vectors:batch", h.batchUpsert)
	h.mux.HandleFunc("DELETE /v1/vectors/{id}", h.delete)
	h.mux.HandleFunc("POST /v1/search", h.search)
	h.mux.HandleFunc("POST /v1/search:batch", h.searchBatch)
	h.mux.HandleFunc("POST /v1/vectors:get", h.getBatch)
	h.mux.HandleFunc("GET /v1/vectors/{id}", h.get)
	h.mux.HandleFunc("PATCH /v1/vectors/{id}", h.updateMetadata)
	h.mux.HandleFunc("GET /v1/vectors", h.list)
	h.mux.HandleFunc("GET /v1/vectors:count", h.count)
	h.mux.HandleFunc("POST /v1/vectors:list", h.listFiltered)
	h.mux.HandleFunc("POST /v1/vectors:delete", h.deleteByFilter)
	h.mux.HandleFunc("GET /v1/tenants", h.listTenants)
	h.mux.HandleFunc("DELETE /v1/tenants/{id}", h.deleteTenant)
	h.mux.HandleFunc("PUT /v1/tenants/{id}/quota", h.setQuota)
	h.mux.HandleFunc("POST /v1/keys", h.createKey)
	h.mux.HandleFunc("GET /v1/keys", h.listKeys)
	h.mux.HandleFunc("DELETE /v1/keys/{id}", h.revokeKey)
	h.mux.HandleFunc("GET /docs", func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "text/html; charset=utf-8")
		_, _ = w.Write(site.Index)
	})
	// A browser opening the server's address gets the API page, not a 404.
	h.mux.Handle("GET /{$}", http.RedirectHandler("/docs", http.StatusFound))
	return h
}

func (h *Handler) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	r.Body = http.MaxBytesReader(w, r.Body, h.maxBody)
	key := auth.FromHeader(r.Header.Get("Authorization"), r.Header.Get("X-API-Key"))
	ctx := auth.WithKey(r.Context(), key)
	// Refuse a missing or unknown key before the body is read, so callers
	// without one can't make the server buffer and decode large requests.
	if kc, ok := h.svc.(interface{ KnownKey(context.Context) error }); ok && strings.HasPrefix(r.URL.Path, "/v1/") {
		if err := kc.KnownKey(ctx); err != nil {
			writeResult(w, nil, err)
			return
		}
	}
	h.mux.ServeHTTP(w, r.WithContext(ctx))
}

type tenantJSON struct {
	TenantID   string  `json:"tenant_id"`
	MaxVectors int64   `json:"max_vectors,omitempty"`
	MaxQPS     float64 `json:"max_qps,omitempty"`
	Dim        int32   `json:"dim,omitempty"`
	Metric     string  `json:"metric,omitempty"` // cosine, l2 or dot
	Index      string  `json:"index,omitempty"`  // hnsw, sq8 or pq
	Fsync      string  `json:"fsync,omitempty"`  // always or interval
}

var metricEnums = map[string]pb.DistanceMetric{
	"": pb.DistanceMetric_DISTANCE_METRIC_UNSPECIFIED, "cosine": pb.DistanceMetric_DISTANCE_METRIC_COSINE,
	"l2": pb.DistanceMetric_DISTANCE_METRIC_L2, "dot": pb.DistanceMetric_DISTANCE_METRIC_DOT,
}

func (h *Handler) createTenant(w http.ResponseWriter, r *http.Request) {
	var body tenantJSON
	if !decodeJSON(w, r, &body) {
		return
	}
	metric, ok := metricEnums[body.Metric]
	if !ok {
		writeError(w, http.StatusBadRequest, "metric must be cosine, l2 or dot")
		return
	}
	resp, err := h.svc.CreateTenant(r.Context(), &pb.CreateTenantRequest{
		TenantId: body.TenantID,
		Quota:    &pb.TenantQuota{MaxVectors: body.MaxVectors, MaxQps: body.MaxQPS},
		Dim:      body.Dim,
		Metric:   metric,
		Index:    body.Index,
		Fsync:    body.Fsync,
	})
	writeResult(w, resp, err)
}

type vectorJSON struct {
	ID       string          `json:"id"`
	Values   []float32       `json:"values"`
	Metadata engine.Metadata `json:"metadata,omitempty"`
	TenantID string          `json:"tenant_id,omitempty"`
	Text     string          `json:"text,omitempty"`
	Sparse   *sparseJSON     `json:"sparse,omitempty"`
	// NamedVectors maps a name to its values.
	NamedVectors map[string][]float32 `json:"named_vectors,omitempty"`
}

type sparseJSON struct {
	Indices []uint32  `json:"indices"`
	Values  []float32 `json:"values"`
}

func (s *sparseJSON) pb() *pb.SparseVector {
	if s == nil {
		return nil
	}
	return &pb.SparseVector{Indices: s.Indices, Values: s.Values}
}

func (v vectorJSON) pb() *pb.Vector {
	out := &pb.Vector{Id: v.ID, Values: v.Values, Metadata: v.Metadata, TenantId: v.TenantID, Text: v.Text, Sparse: v.Sparse.pb()}
	for name, vals := range v.NamedVectors {
		if out.NamedVectors == nil {
			out.NamedVectors = map[string]*pb.DenseVector{}
		}
		out.NamedVectors[name] = &pb.DenseVector{Values: vals}
	}
	return out
}

func (h *Handler) insert(w http.ResponseWriter, r *http.Request) {
	var body struct {
		vectorJSON
		IfSequence *uint64 `json:"if_sequence,omitempty"`
	}
	if !decodeJSON(w, r, &body) {
		return
	}
	resp, err := h.svc.Insert(r.Context(), &pb.InsertRequest{Vector: body.pb(), IfSequence: body.IfSequence})
	writeResult(w, resp, err)
}

func (h *Handler) batchUpsert(w http.ResponseWriter, r *http.Request) {
	var body struct {
		Vectors  []vectorJSON `json:"vectors"`
		TenantID string       `json:"tenant_id"` // for vectors that don't set their own
	}
	if !decodeJSON(w, r, &body) {
		return
	}
	vectors := make([]*pb.Vector, len(body.Vectors))
	for i, v := range body.Vectors {
		vectors[i] = v.pb()
	}
	resp, err := h.svc.BatchUpsert(r.Context(), &pb.BatchUpsertRequest{Vectors: vectors, TenantId: body.TenantID})
	writeResult(w, resp, err)
}

func (h *Handler) delete(w http.ResponseWriter, r *http.Request) {
	resp, err := h.svc.Delete(r.Context(), &pb.DeleteRequest{
		Id:       r.PathValue("id"),
		TenantId: r.URL.Query().Get("tenant_id"),
	})
	writeResult(w, resp, err)
}

// Filters is the short form, equality only. Where takes any operator:
// {"key": "price", "op": "lt", "value": "10"} or
// {"key": "tier", "op": "in", "values": ["pro", "team"]}.
type searchJSON struct {
	Query       []float32                     `json:"query"`
	TopK        int32                         `json:"top_k"`
	EfSearch    int32                         `json:"ef_search,omitempty"`
	MaxScore    *float32                      `json:"max_score,omitempty"`
	WithVectors bool                          `json:"with_vectors,omitempty"`
	TextQuery   string                        `json:"text_query,omitempty"`
	SparseQuery *sparseJSON                   `json:"sparse_query,omitempty"`
	GroupBy     string                        `json:"group_by,omitempty"`
	GroupSize   int32                         `json:"group_size,omitempty"`
	VectorName  string                        `json:"vector_name,omitempty"`
	Filters     map[string]engine.FilterValue `json:"filters,omitempty"`
	Where       []whereJSON                   `json:"where,omitempty"`
	TenantID    string                        `json:"tenant_id,omitempty"`
}

type whereJSON struct {
	Key    string               `json:"key"`
	Op     string               `json:"op"`
	Value  engine.FilterValue   `json:"value,omitempty"`
	Values []engine.FilterValue `json:"values,omitempty"`
}

var filterOps = map[string]pb.FilterOp{
	"": pb.FilterOp_FILTER_OP_EQ, "eq": pb.FilterOp_FILTER_OP_EQ, "ne": pb.FilterOp_FILTER_OP_NE,
	"in": pb.FilterOp_FILTER_OP_IN, "not_in": pb.FilterOp_FILTER_OP_NOT_IN,
	"gt": pb.FilterOp_FILTER_OP_GT, "gte": pb.FilterOp_FILTER_OP_GTE,
	"lt": pb.FilterOp_FILTER_OP_LT, "lte": pb.FilterOp_FILTER_OP_LTE,
	"exists": pb.FilterOp_FILTER_OP_EXISTS,
}

func (h *Handler) search(w http.ResponseWriter, r *http.Request) {
	var body searchJSON
	if !decodeJSON(w, r, &body) {
		return
	}
	req, msg := body.request()
	if msg != "" {
		writeError(w, http.StatusBadRequest, msg)
		return
	}
	resp, err := h.svc.Search(r.Context(), req)
	writeResult(w, resp, err)
}

func (h *Handler) searchBatch(w http.ResponseWriter, r *http.Request) {
	var body struct {
		Searches []searchJSON `json:"searches"`
	}
	if !decodeJSON(w, r, &body) {
		return
	}
	req := &pb.SearchBatchRequest{Searches: make([]*pb.SearchRequest, len(body.Searches))}
	for i, b := range body.Searches {
		var msg string
		if req.Searches[i], msg = b.request(); msg != "" {
			writeError(w, http.StatusBadRequest, fmt.Sprintf("search %d: %s", i, msg))
			return
		}
	}
	resp, err := h.svc.SearchBatch(r.Context(), req)
	writeResult(w, resp, err)
}

func (h *Handler) getBatch(w http.ResponseWriter, r *http.Request) {
	var body struct {
		IDs      []string `json:"ids"`
		TenantID string   `json:"tenant_id,omitempty"`
	}
	if !decodeJSON(w, r, &body) {
		return
	}
	resp, err := h.svc.GetBatch(r.Context(), &pb.GetBatchRequest{Ids: body.IDs, TenantId: body.TenantID})
	writeResult(w, resp, err)
}

// filterJSON is the filters and where fields of a search, list or
// delete body.
type filterJSON struct {
	Filters  map[string]engine.FilterValue `json:"filters,omitempty"`
	Where    []whereJSON                   `json:"where,omitempty"`
	TenantID string                        `json:"tenant_id,omitempty"`
}

func (h *Handler) listFiltered(w http.ResponseWriter, r *http.Request) {
	var body struct {
		filterJSON
		PageToken string `json:"page_token,omitempty"`
		PageSize  int32  `json:"page_size,omitempty"`
	}
	if !decodeJSON(w, r, &body) {
		return
	}
	filters, msg := pbFilters(body.Filters, body.Where)
	if msg != "" {
		writeError(w, http.StatusBadRequest, msg)
		return
	}
	resp, err := h.svc.List(r.Context(), &pb.ListRequest{TenantId: body.TenantID, PageToken: body.PageToken, PageSize: body.PageSize, Filters: filters})
	writeResult(w, resp, err)
}

func (h *Handler) deleteByFilter(w http.ResponseWriter, r *http.Request) {
	var body filterJSON
	if !decodeJSON(w, r, &body) {
		return
	}
	filters, msg := pbFilters(body.Filters, body.Where)
	if msg != "" {
		writeError(w, http.StatusBadRequest, msg)
		return
	}
	resp, err := h.svc.DeleteByFilter(r.Context(), &pb.DeleteByFilterRequest{TenantId: body.TenantID, Filters: filters})
	writeResult(w, resp, err)
}

// pbFilters converts the JSON filter forms, or returns a message saying
// what's wrong.
func pbFilters(eq map[string]engine.FilterValue, where []whereJSON) ([]*pb.MetadataFilter, string) {
	filters := make([]*pb.MetadataFilter, 0, len(eq)+len(where))
	for k, v := range eq {
		filters = append(filters, &pb.MetadataFilter{Key: k, Value: string(v)})
	}
	for _, f := range where {
		op, ok := filterOps[f.Op]
		if !ok {
			return nil, "unknown filter op " + strconv.Quote(f.Op)
		}
		values := make([]string, len(f.Values))
		for i, v := range f.Values {
			values[i] = string(v)
		}
		filters = append(filters, &pb.MetadataFilter{Key: f.Key, Op: op, Value: string(f.Value), Values: values})
	}
	return filters, ""
}

// request is body as a SearchRequest, or a message saying what's wrong.
func (body searchJSON) request() (*pb.SearchRequest, string) {
	filters, msg := pbFilters(body.Filters, body.Where)
	if msg != "" {
		return nil, msg
	}
	return &pb.SearchRequest{
		Query: body.Query, TopK: body.TopK, EfSearch: body.EfSearch, Filters: filters, TenantId: body.TenantID,
		MaxScore: body.MaxScore, WithVectors: body.WithVectors,
		TextQuery: body.TextQuery, SparseQuery: body.SparseQuery.pb(),
		GroupBy: body.GroupBy, GroupSize: body.GroupSize, VectorName: body.VectorName,
	}, ""
}

func (h *Handler) get(w http.ResponseWriter, r *http.Request) {
	resp, err := h.svc.Get(r.Context(), &pb.GetRequest{
		Id: r.PathValue("id"), TenantId: r.URL.Query().Get("tenant_id"),
	})
	writeResult(w, resp, err)
}

func (h *Handler) updateMetadata(w http.ResponseWriter, r *http.Request) {
	var body struct {
		Metadata engine.Metadata `json:"metadata"`
		TenantID string          `json:"tenant_id,omitempty"`
	}
	if !decodeJSON(w, r, &body) {
		return
	}
	resp, err := h.svc.UpdateMetadata(r.Context(), &pb.UpdateMetadataRequest{
		Id: r.PathValue("id"), Metadata: body.Metadata, TenantId: body.TenantID,
	})
	writeResult(w, resp, err)
}

func (h *Handler) list(w http.ResponseWriter, r *http.Request) {
	q := r.URL.Query()
	size, err := strconv.ParseInt(cmp.Or(q.Get("page_size"), "0"), 10, 32)
	if err != nil || size < 0 {
		writeError(w, http.StatusBadRequest, "page_size must be a non-negative 32-bit integer")
		return
	}
	resp, err := h.svc.List(r.Context(), &pb.ListRequest{
		TenantId: q.Get("tenant_id"), PageToken: q.Get("page_token"), PageSize: int32(size),
	})
	writeResult(w, resp, err)
}

func (h *Handler) count(w http.ResponseWriter, r *http.Request) {
	resp, err := h.svc.Count(r.Context(), &pb.CountRequest{TenantId: r.URL.Query().Get("tenant_id")})
	writeResult(w, resp, err)
}

func (h *Handler) listTenants(w http.ResponseWriter, r *http.Request) {
	resp, err := h.svc.ListTenants(r.Context(), &pb.ListTenantsRequest{})
	writeResult(w, resp, err)
}

func (h *Handler) deleteTenant(w http.ResponseWriter, r *http.Request) {
	resp, err := h.svc.DeleteTenant(r.Context(), &pb.DeleteTenantRequest{TenantId: r.PathValue("id")})
	writeResult(w, resp, err)
}

func (h *Handler) setQuota(w http.ResponseWriter, r *http.Request) {
	var body tenantJSON
	if !decodeJSON(w, r, &body) {
		return
	}
	resp, err := h.svc.SetQuota(r.Context(), &pb.SetQuotaRequest{
		TenantId: r.PathValue("id"),
		Quota:    &pb.TenantQuota{MaxVectors: body.MaxVectors, MaxQps: body.MaxQPS},
	})
	writeResult(w, resp, err)
}

func (h *Handler) createKey(w http.ResponseWriter, r *http.Request) {
	var body struct {
		Name    string   `json:"name"`
		Tenants []string `json:"tenants"`
		Admin   bool     `json:"admin"`
		TTL     int64    `json:"ttl_seconds"`
	}
	if !decodeJSON(w, r, &body) {
		return
	}
	resp, err := h.svc.CreateAPIKey(r.Context(), &pb.CreateAPIKeyRequest{Name: body.Name, Tenants: body.Tenants, Admin: body.Admin, TtlSeconds: body.TTL})
	writeResult(w, resp, err)
}

func (h *Handler) listKeys(w http.ResponseWriter, r *http.Request) {
	resp, err := h.svc.ListAPIKeys(r.Context(), &pb.ListAPIKeysRequest{})
	writeResult(w, resp, err)
}

func (h *Handler) revokeKey(w http.ResponseWriter, r *http.Request) {
	resp, err := h.svc.RevokeAPIKey(r.Context(), &pb.RevokeAPIKeyRequest{Id: r.PathValue("id")})
	writeResult(w, resp, err)
}

func decodeJSON(w http.ResponseWriter, r *http.Request, v any) bool {
	dec := json.NewDecoder(r.Body)
	dec.DisallowUnknownFields()
	if err := dec.Decode(v); err != nil {
		code := http.StatusBadRequest
		var tooBig *http.MaxBytesError
		if errors.As(err, &tooBig) {
			code = http.StatusRequestEntityTooLarge
		}
		writeError(w, code, err.Error())
		return false
	}
	if err := dec.Decode(&struct{}{}); err != io.EOF {
		writeError(w, http.StatusBadRequest, "request body must contain exactly one JSON value")
		return false
	}
	return true
}

// writeResult writes resp as JSON with every field present (see
// protoJSON), or err as an error body.
func writeResult(w http.ResponseWriter, resp proto.Message, err error) {
	if err != nil {
		st := status.Convert(err)
		if st.Code() == codes.ResourceExhausted {
			w.Header().Set("Retry-After", "1") // rate limits refill every second
		}
		if info := writeoutcome.Info(err, writeoutcome.BatchIncomplete); info != nil {
			w.Header().Set("Content-Type", "application/json")
			w.WriteHeader(statusCodeFor(err))
			_ = json.NewEncoder(w).Encode(map[string]any{
				"error": st.Message(), "code": grpcCodeName(st.Code().String()), "batch_outcome": info.Metadata,
			})
			return
		}
		writeErrorCode(w, statusCodeFor(err), st.Code().String(), st.Message())
		return
	}
	body, marshalErr := json.Marshal(protoJSON(resp.ProtoReflect()))
	if marshalErr != nil {
		writeErrorCode(w, http.StatusInternalServerError, codes.Internal.String(), "could not encode response")
		return
	}
	w.Header().Set("Content-Type", "application/json")
	_, _ = w.Write(append(body, '\n'))
}

func statusCodeFor(err error) int {
	switch status.Code(err) {
	case codes.InvalidArgument:
		return http.StatusBadRequest
	case codes.Aborted, codes.FailedPrecondition:
		return http.StatusConflict // e.g. a full quota or a damaged tenant
	case codes.Unavailable:
		return http.StatusServiceUnavailable
	case codes.NotFound:
		return http.StatusNotFound
	case codes.AlreadyExists:
		return http.StatusConflict
	case codes.Unauthenticated:
		return http.StatusUnauthorized
	case codes.PermissionDenied:
		return http.StatusForbidden
	case codes.ResourceExhausted:
		return http.StatusTooManyRequests
	default:
		return http.StatusInternalServerError
	}
}

// writeError writes {"error": msg, "code": "INVALID_ARGUMENT"}: the
// message as a plain string, and the gRPC status name to switch on.
// Only request-decoding problems come through here, so the code is
// always INVALID_ARGUMENT.
func writeError(w http.ResponseWriter, code int, msg string) {
	writeErrorCode(w, code, codes.InvalidArgument.String(), msg)
}

func writeErrorCode(w http.ResponseWriter, code int, grpcCode, msg string) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(code)
	_ = json.NewEncoder(w).Encode(map[string]string{"error": msg, "code": grpcCodeName(grpcCode)})
}

// grpcCodeName is "NOT_FOUND" for codes.NotFound's String(), "NotFound".
func grpcCodeName(s string) string {
	var b strings.Builder
	for i, r := range s {
		if i > 0 && r >= 'A' && r <= 'Z' {
			b.WriteByte('_')
		}
		b.WriteRune(r)
	}
	return strings.ToUpper(b.String())
}
