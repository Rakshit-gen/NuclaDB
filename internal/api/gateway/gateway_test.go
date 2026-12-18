package gateway

import (
	"bytes"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"testing"

	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	grpcapi "github.com/Rakshit-gen/nucladb/internal/api/grpc"
	"github.com/Rakshit-gen/nucladb/internal/api/writeoutcome"
	"github.com/Rakshit-gen/nucladb/internal/auth"
	"github.com/Rakshit-gen/nucladb/internal/engine"
	"github.com/Rakshit-gen/nucladb/internal/index/hnsw"
)

func newTestHandler(t *testing.T) *Handler {
	t.Helper()
	store, err := engine.OpenStore(t.TempDir(), hnsw.Config{Dim: 4, M: 16, EfConstruction: 100, Metric: hnsw.L2(), Seed: 1})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { store.Close() })
	return New(grpcapi.New(store), 1<<20)
}

func doJSON(t *testing.T, h *Handler, method, path string, body any) (int, map[string]any) {
	t.Helper()
	var buf bytes.Buffer
	if body != nil {
		if err := json.NewEncoder(&buf).Encode(body); err != nil {
			t.Fatal(err)
		}
	}
	req := httptest.NewRequest(method, path, &buf)
	rec := httptest.NewRecorder()
	h.ServeHTTP(rec, req)

	var out map[string]any
	if rec.Body.Len() > 0 {
		if err := json.Unmarshal(rec.Body.Bytes(), &out); err != nil {
			t.Fatalf("response not JSON: %s (%v)", rec.Body.String(), err)
		}
	}
	return rec.Code, out
}

func TestRESTInsertSearchDelete(t *testing.T) {
	h := newTestHandler(t)

	code, resp := doJSON(t, h, "POST", "/v1/vectors", map[string]any{
		"id": "1", "values": []float32{1, 0, 0, 0}, "metadata": map[string]string{"team": "search"},
	})
	if code != 200 || resp["id"] != "1" {
		t.Fatalf("insert: code=%d resp=%v", code, resp)
	}

	code, resp = doJSON(t, h, "POST", "/v1/search", map[string]any{
		"query": []float32{1, 0, 0, 0}, "top_k": 1,
	})
	if code != 200 {
		t.Fatalf("search: code=%d resp=%v", code, resp)
	}
	matches, _ := resp["matches"].([]any)
	if len(matches) != 1 {
		t.Fatalf("search: expected 1 match, got %v", resp)
	}
	if m, _ := matches[0].(map[string]any); m["score"] != 0.0 {
		t.Fatalf("search: an exact match should say score 0, got %v", matches[0])
	}

	code, resp = doJSON(t, h, "DELETE", "/v1/vectors/1", nil)
	if code != 200 || resp["deleted"] != true {
		t.Fatalf("delete: code=%d resp=%v", code, resp)
	}
	// Again: nothing left to delete, still not an error.
	code, resp = doJSON(t, h, "DELETE", "/v1/vectors/1", nil)
	if code != 200 || resp["deleted"] != false {
		t.Fatalf("second delete: code=%d resp=%v", code, resp)
	}
}

func TestRESTBatchUpsert(t *testing.T) {
	h := newTestHandler(t)

	code, resp := doJSON(t, h, "POST", "/v1/vectors:batch", map[string]any{
		"vectors": []map[string]any{
			{"id": "1", "values": []float32{1, 0, 0, 0}},
			{"id": "2", "values": []float32{0, 1, 0, 0}},
		},
	})
	if code != 200 || resp["upserted"] != float64(2) {
		t.Fatalf("batch-upsert: code=%d resp=%v", code, resp)
	}
}

func TestRESTBadRequest(t *testing.T) {
	h := newTestHandler(t)
	code, resp := doJSON(t, h, "POST", "/v1/vectors", map[string]any{
		"id": "", "values": []float32{1, 0, 0, 0},
	})
	if code != 400 {
		t.Fatalf("expected 400 for an empty id, got %d (%v)", code, resp)
	}
}

func TestRESTRejectsOversizedBodyAndHugeTopK(t *testing.T) {
	h := newTestHandler(t) // 1 MiB body limit

	big := make([]float32, 1_000_000) // about 2 MB of JSON
	if code, _ := doJSON(t, h, "POST", "/v1/vectors", map[string]any{"id": "1", "values": big}); code != 413 {
		t.Fatalf("oversized body: code=%d, want 413", code)
	}
	for _, body := range []map[string]any{
		{"query": []float32{1, 0, 0, 0}, "top_k": grpcapi.MaxTopK + 1},
		{"query": []float32{1, 0, 0, 0}, "top_k": 1, "ef_search": grpcapi.MaxEf + 1},
	} {
		if code, _ := doJSON(t, h, "POST", "/v1/search", body); code != 400 {
			t.Fatalf("search %v: code=%d, want 400", body, code)
		}
	}
}

func TestRESTGetListCountUpdateAndTenantAdmin(t *testing.T) {
	h := newTestHandler(t)
	for i, v := range [][]float32{{1, 0, 0, 0}, {0, 1, 0, 0}, {0, 0, 1, 0}} {
		id := string(rune('1' + i))
		if code, resp := doJSON(t, h, "POST", "/v1/vectors", map[string]any{"id": id, "values": v}); code != 200 {
			t.Fatalf("insert %s: %d %v", id, code, resp)
		}
	}

	code, resp := doJSON(t, h, "PATCH", "/v1/vectors/2", map[string]any{"metadata": map[string]string{"k": "v"}})
	if code != 200 {
		t.Fatalf("patch: %d %v", code, resp)
	}
	code, resp = doJSON(t, h, "GET", "/v1/vectors/2", nil)
	vec, _ := resp["vector"].(map[string]any)
	if code != 200 || vec["metadata"].(map[string]any)["k"] != "v" {
		t.Fatalf("get: %d %v", code, resp)
	}
	if code, _ := doJSON(t, h, "GET", "/v1/vectors/99", nil); code != 404 {
		t.Fatalf("get missing: %d", code)
	}

	code, resp = doJSON(t, h, "GET", "/v1/vectors?page_size=2", nil)
	if code != 200 || len(resp["ids"].([]any)) != 2 || resp["next_page_token"] != "3" {
		t.Fatalf("list page 1: %d %v", code, resp)
	}
	code, resp = doJSON(t, h, "GET", "/v1/vectors?page_size=2&page_token=3", nil)
	if code != 200 || len(resp["ids"].([]any)) != 1 || resp["next_page_token"] != "" {
		t.Fatalf("list page 2: %d %v", code, resp)
	}
	if code, resp = doJSON(t, h, "GET", "/v1/vectors:count", nil); code != 200 || resp["count"] != float64(3) {
		t.Fatalf("count: %d %v", code, resp)
	}

	if code, resp = doJSON(t, h, "POST", "/v1/tenants", map[string]any{"tenant_id": "t1", "index": "pq"}); code != 200 {
		t.Fatalf("create tenant: %d %v", code, resp)
	}
	if code, _ := doJSON(t, h, "POST", "/v1/tenants", map[string]any{"tenant_id": "t2", "index": "pq", "metric": "dot"}); code != 400 {
		t.Fatalf("pq with dot: %d, want 400", code)
	}
	if code, resp = doJSON(t, h, "PUT", "/v1/tenants/t1/quota", map[string]any{"max_vectors": 5}); code != 200 {
		t.Fatalf("set quota: %d %v", code, resp)
	}
	code, resp = doJSON(t, h, "GET", "/v1/tenants", nil)
	tenants, _ := resp["tenants"].([]any)
	if code != 200 || len(tenants) != 2 {
		t.Fatalf("list tenants: %d %v", code, resp)
	}
	for _, tn := range tenants {
		tn := tn.(map[string]any)
		if want := map[string]string{"default": "hnsw", "t1": "pq"}[tn["tenant_id"].(string)]; tn["index"] != want {
			t.Fatalf("tenant %v: index %v, want %s", tn["tenant_id"], tn["index"], want)
		}
	}
	if code, _ := doJSON(t, h, "DELETE", "/v1/tenants/t1", nil); code != 200 {
		t.Fatalf("delete tenant: %d", code)
	}
	if code, _ := doJSON(t, h, "DELETE", "/v1/tenants/default", nil); code != 400 {
		t.Fatalf("delete default tenant: %d, want 400", code)
	}
}

func TestRESTWhereFilters(t *testing.T) {
	h := newTestHandler(t)
	for i, price := range []string{"5", "15", "25"} {
		v := []float32{float32(i + 1), 1, 0, 0}
		if code, resp := doJSON(t, h, "POST", "/v1/vectors", map[string]any{
			"id": string(rune('1' + i)), "values": v, "metadata": map[string]string{"price": price},
		}); code != 200 {
			t.Fatalf("insert: %d %v", code, resp)
		}
	}
	code, resp := doJSON(t, h, "POST", "/v1/search", map[string]any{
		"query": []float32{1, 1, 0, 0}, "top_k": 3,
		"where": []map[string]any{{"key": "price", "op": "gte", "value": "15"}},
	})
	if code != 200 || len(resp["matches"].([]any)) != 2 {
		t.Fatalf("where gte: %d %v", code, resp)
	}
	if code, _ := doJSON(t, h, "POST", "/v1/search", map[string]any{
		"query": []float32{1, 1, 0, 0}, "top_k": 3,
		"where": []map[string]any{{"key": "price", "op": "between", "value": "1"}},
	}); code != 400 {
		t.Fatalf("unknown op: %d, want 400", code)
	}
}

func TestRESTAPIKeys(t *testing.T) {
	store, err := engine.OpenStore(t.TempDir(), hnsw.Config{Dim: 4, Metric: hnsw.L2(), Seed: 1})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { store.Close() })
	svc := grpcapi.New(store)
	path := filepath.Join(t.TempDir(), "keys.json")
	os.WriteFile(path, []byte(`[
		{"key": "admin-key-0123456789", "tenants": ["*"], "admin": true},
		{"key": "user-key-01234567890", "tenants": ["default"]}
	]`), 0o600)
	keys, err := auth.Load(path)
	if err != nil {
		t.Fatal(err)
	}
	svc.RequireKeys(keys)
	h := New(svc, 1<<20)

	call := func(method, path, key string, body any) int {
		var buf bytes.Buffer
		json.NewEncoder(&buf).Encode(body)
		req := httptest.NewRequest(method, path, &buf)
		if key != "" {
			req.Header.Set("Authorization", "Bearer "+key)
		}
		rec := httptest.NewRecorder()
		h.ServeHTTP(rec, req)
		return rec.Code
	}
	vec := map[string]any{"id": "1", "values": []float32{1, 0, 0, 0}}
	if code := call("POST", "/v1/vectors", "", vec); code != 401 {
		t.Fatalf("no key: %d, want 401", code)
	}
	if code := call("POST", "/v1/vectors", "user-key-01234567890", vec); code != 200 {
		t.Fatalf("user key: %d, want 200", code)
	}
	if code := call("POST", "/v1/tenants", "user-key-01234567890", map[string]any{"tenant_id": "x"}); code != 403 {
		t.Fatalf("user key creating a tenant: %d, want 403", code)
	}
	if code := call("POST", "/v1/tenants", "admin-key-0123456789", map[string]any{"tenant_id": "x"}); code != 200 {
		t.Fatalf("admin key creating a tenant: %d, want 200", code)
	}
	vec["tenant_id"] = "x"
	if code := call("POST", "/v1/vectors", "user-key-01234567890", vec); code != 403 {
		t.Fatalf("user key on another tenant: %d, want 403", code)
	}
}

func TestRESTIssuedKeys(t *testing.T) {
	dir := t.TempDir()
	store, err := engine.OpenStore(dir, hnsw.Config{Dim: 4, Metric: hnsw.L2(), Seed: 1})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { store.Close() })
	svc := grpcapi.New(store)
	keys, err := auth.New([]auth.Key{{Key: "admin-key-0123456789", Tenants: []string{"*"}, Admin: true}})
	if err != nil {
		t.Fatal(err)
	}
	if err := keys.IssuedFrom(filepath.Join(dir, "api_keys.json")); err != nil {
		t.Fatal(err)
	}
	svc.RequireKeys(keys)
	h := New(svc, 1<<20)

	call := func(method, path, key string, body any, out any) int {
		var buf bytes.Buffer
		if body != nil {
			json.NewEncoder(&buf).Encode(body)
		}
		req := httptest.NewRequest(method, path, &buf)
		req.Header.Set("X-API-Key", key)
		rec := httptest.NewRecorder()
		h.ServeHTTP(rec, req)
		if out != nil {
			json.NewDecoder(rec.Body).Decode(out)
		}
		return rec.Code
	}
	const admin = "admin-key-0123456789"

	var created struct {
		Key  string `json:"key"`
		Info struct {
			ID string `json:"id"`
		} `json:"info"`
	}
	if code := call("POST", "/v1/keys", admin, map[string]any{"name": "ci", "tenants": []string{"default"}}, &created); code != 200 || created.Key == "" {
		t.Fatalf("create: %d %+v", code, created)
	}
	vec := map[string]any{"id": "1", "values": []float32{1, 0, 0, 0}}
	if code := call("POST", "/v1/vectors", created.Key, vec, nil); code != 200 {
		t.Fatalf("issued key insert: %d", code)
	}
	if code := call("GET", "/v1/keys", created.Key, nil, nil); code != 403 {
		t.Fatalf("issued key listing keys: %d, want 403", code)
	}
	var list struct {
		Keys []map[string]any `json:"keys"`
	}
	if code := call("GET", "/v1/keys", admin, nil, &list); code != 200 || len(list.Keys) != 1 {
		t.Fatalf("list: %d %+v", code, list)
	}
	if _, leaked := list.Keys[0]["key"]; leaked {
		t.Fatal("list returned a key")
	}
	if code := call("DELETE", "/v1/keys/"+created.Info.ID, admin, nil, nil); code != 200 {
		t.Fatalf("revoke: %d", code)
	}
	if code := call("POST", "/v1/vectors", created.Key, vec, nil); code != 401 {
		t.Fatalf("revoked key insert: %d, want 401", code)
	}
	if code := call("DELETE", "/v1/keys/"+created.Info.ID, admin, nil, nil); code != 404 {
		t.Fatalf("second revoke: %d, want 404", code)
	}
}

// explodingBody fails the test if the handler reads it.
type explodingBody struct{ t *testing.T }

func (b explodingBody) Read([]byte) (int, error) {
	b.t.Error("body read before the key was checked")
	return 0, io.EOF
}

func TestRESTChecksKeyBeforeReadingBody(t *testing.T) {
	store, err := engine.OpenStore(t.TempDir(), hnsw.Config{Dim: 4, Metric: hnsw.L2(), Seed: 1})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { store.Close() })
	svc := grpcapi.New(store)
	keys, err := auth.New([]auth.Key{{Key: "admin-key-0123456789", Tenants: []string{"*"}, Admin: true}})
	if err != nil {
		t.Fatal(err)
	}
	svc.RequireKeys(keys)
	h := New(svc, 1<<20)
	for _, key := range []string{"", "wrong-key-0123456789"} {
		req := httptest.NewRequest("POST", "/v1/vectors:batch", io.NopCloser(explodingBody{t}))
		if key != "" {
			req.Header.Set("Authorization", "Bearer "+key)
		}
		rec := httptest.NewRecorder()
		h.ServeHTTP(rec, req)
		if rec.Code != 401 {
			t.Fatalf("key %q: code %d, want 401", key, rec.Code)
		}
	}
}

func TestRESTErrorAndListingShapes(t *testing.T) {
	h := newTestHandler(t)
	code, resp := doJSON(t, h, "POST", "/v1/tenants", map[string]any{"tenant_id": "tiny", "max_vectors": 1, "dim": 2})
	if code != 200 {
		t.Fatalf("create: %d %v", code, resp)
	}
	vec := func(id string) map[string]any {
		return map[string]any{"tenant_id": "tiny", "id": id, "values": []float32{1, 2}}
	}
	if code, resp = doJSON(t, h, "POST", "/v1/vectors", vec("1")); code != 200 {
		t.Fatalf("insert: %d %v", code, resp)
	}
	// A full quota won't clear by waiting, so it isn't a 429.
	code, resp = doJSON(t, h, "POST", "/v1/vectors", vec("2"))
	if code != 409 || resp["code"] != "FAILED_PRECONDITION" || resp["error"] != "tenant storage quota exceeded" {
		t.Fatalf("over quota: %d %v", code, resp)
	}
	code, resp = doJSON(t, h, "GET", "/v1/vectors:count?tenant_id=nope", nil)
	if code != 404 || resp["code"] != "NOT_FOUND" || strings.Contains(resp["error"].(string), "rpc error") {
		t.Fatalf("missing tenant: %d %v", code, resp)
	}
	code, resp = doJSON(t, h, "GET", "/v1/tenants", nil)
	if code != 200 {
		t.Fatalf("list tenants: %d %v", code, resp)
	}
	for _, ti := range resp["tenants"].([]any) {
		ti := ti.(map[string]any)
		if m := ti["metric"]; m != "cosine" && m != "l2" && m != "dot" {
			t.Errorf("%v: metric %v, want a name such as \"cosine\"", ti["tenant_id"], m)
		}
		if _, ok := ti["vector_count"].(float64); !ok {
			t.Errorf("%v: vector_count missing or not a number: %v", ti["tenant_id"], ti)
		}
	}
}

func TestRESTRateLimitSetsRetryAfter(t *testing.T) {
	h := newTestHandler(t)
	if code, resp := doJSON(t, h, "POST", "/v1/tenants", map[string]any{"tenant_id": "slow", "max_qps": 1, "dim": 2}); code != 200 {
		t.Fatalf("create: %d %v", code, resp)
	}
	for i := 0; i < 5; i++ {
		body, _ := json.Marshal(map[string]any{"tenant_id": "slow", "id": strconv.Itoa(i + 1), "values": []float32{1, 2}})
		rec := httptest.NewRecorder()
		h.ServeHTTP(rec, httptest.NewRequest("POST", "/v1/vectors", bytes.NewReader(body)))
		if rec.Code == 429 {
			if rec.Header().Get("Retry-After") == "" {
				t.Fatal("429 without Retry-After")
			}
			return
		}
	}
	t.Fatal("never rate limited")
}

func TestRESTBatchTakesTopLevelTenant(t *testing.T) {
	h := newTestHandler(t)
	if code, resp := doJSON(t, h, "POST", "/v1/tenants", map[string]any{"tenant_id": "docs", "dim": 2}); code != 200 {
		t.Fatalf("create: %d %v", code, resp)
	}
	code, resp := doJSON(t, h, "POST", "/v1/vectors:batch", map[string]any{
		"tenant_id": "docs",
		"vectors":   []map[string]any{{"id": "1", "values": []float32{1, 0}}, {"id": "2", "values": []float32{0, 1}}},
	})
	if code != 200 {
		t.Fatalf("batch: %d %v", code, resp)
	}
	if code, resp = doJSON(t, h, "GET", "/v1/vectors:count?tenant_id=docs", nil); code != 200 || resp["count"] != "2" && resp["count"] != float64(2) {
		t.Fatalf("count: %d %v", code, resp)
	}
}

// Each tenant's reads over REST see only that tenant's vectors, including when two tenants
// use the same id. The engine checks this too; this covers the JSON layer on top of it.
func TestRESTReadsStayInTheirTenant(t *testing.T) {
	h := newTestHandler(t)
	for _, tenant := range []string{"acme", "globex"} {
		if code, resp := doJSON(t, h, "POST", "/v1/tenants", map[string]any{"tenant_id": tenant, "dim": 2}); code != 200 {
			t.Fatalf("create %s: %d %v", tenant, code, resp)
		}
	}
	insert := func(tenant, id string, v []float32) {
		t.Helper()
		body := map[string]any{"tenant_id": tenant, "id": id, "values": v, "metadata": map[string]string{"owner": tenant}}
		if code, resp := doJSON(t, h, "POST", "/v1/vectors", body); code != 200 {
			t.Fatalf("insert %s/%s: %d %v", tenant, id, code, resp)
		}
	}
	insert("acme", "shared", []float32{1, 0})
	insert("acme", "acme-only", []float32{0.9, 0.1})
	insert("globex", "shared", []float32{0, 1})

	// Every match must belong to tenant, and the ids must be exactly want.
	check := func(what, tenant string, matches []any, want ...string) {
		t.Helper()
		var ids []string
		for _, m := range matches {
			m := m.(map[string]any)
			if owner := m["metadata"].(map[string]any)["owner"]; owner != tenant {
				t.Fatalf("%s as %s returned %v's vector: %v", what, tenant, owner, matches)
			}
			ids = append(ids, m["id"].(string))
		}
		if strings.Join(ids, ",") != strings.Join(want, ",") {
			t.Fatalf("%s as %s: ids %v, want %v", what, tenant, ids, want)
		}
	}

	// A query that sits right on acme's vectors still finds only globex's in globex.
	_, resp := doJSON(t, h, "POST", "/v1/search", map[string]any{"tenant_id": "globex", "query": []float32{1, 0}, "top_k": 10})
	check("search", "globex", resp["matches"].([]any), "shared")
	_, resp = doJSON(t, h, "POST", "/v1/search", map[string]any{"tenant_id": "acme", "query": []float32{1, 0}, "top_k": 10})
	check("search", "acme", resp["matches"].([]any), "shared", "acme-only")

	code, resp := doJSON(t, h, "POST", "/v1/search:batch", map[string]any{"searches": []map[string]any{
		{"tenant_id": "globex", "query": []float32{1, 0}, "top_k": 10},
		{"tenant_id": "acme", "query": []float32{0, 1}, "top_k": 10},
	}})
	if code != 200 {
		t.Fatalf("batch search: %d %v", code, resp)
	}
	results := resp["results"].([]any)
	check("batch search", "globex", results[0].(map[string]any)["matches"].([]any), "shared")
	check("batch search", "acme", results[1].(map[string]any)["matches"].([]any), "acme-only", "shared")

	if code, resp = doJSON(t, h, "GET", "/v1/vectors/acme-only?tenant_id=globex", nil); code != 404 {
		t.Fatalf("get acme's id as globex: %d %v", code, resp)
	}
	_, resp = doJSON(t, h, "GET", "/v1/vectors/shared?tenant_id=globex", nil)
	vec, _ := resp["vector"].(map[string]any)
	if owner := vec["metadata"].(map[string]any)["owner"]; owner != "globex" {
		t.Fatalf("get shared as globex returned %v's vector: %v", owner, resp)
	}
	if _, resp = doJSON(t, h, "GET", "/v1/vectors:count?tenant_id=globex", nil); resp["count"] != "1" && resp["count"] != float64(1) {
		t.Fatalf("count globex: %v", resp)
	}
}

func TestRootRedirectsToDocs(t *testing.T) {
	h := newTestHandler(t)
	rec := httptest.NewRecorder()
	h.ServeHTTP(rec, httptest.NewRequest("GET", "/", nil))
	if rec.Code != 302 || rec.Header().Get("Location") != "/docs" {
		t.Fatalf("GET /: %d %q", rec.Code, rec.Header().Get("Location"))
	}
}

func TestRESTTypedMetadata(t *testing.T) {
	h := newTestHandler(t)
	if code, resp := doJSON(t, h, "POST", "/v1/tenants", map[string]any{"tenant_id": "docs", "dim": 2}); code != 200 {
		t.Fatalf("create: %d %v", code, resp)
	}
	for id, md := range map[string]map[string]any{
		"1": {"year": 2024, "score": 0.5, "draft": false, "tags": []string{"go", "db"}, "title": "a"},
		"2": {"year": 2019, "draft": true, "tags": []string{"py"}},
	} {
		if code, resp := doJSON(t, h, "POST", "/v1/vectors", map[string]any{"tenant_id": "docs", "id": id, "values": []float32{1, 0}, "metadata": md}); code != 200 {
			t.Fatalf("insert %s: %d %v", id, code, resp)
		}
	}
	code, resp := doJSON(t, h, "GET", "/v1/vectors/1?tenant_id=docs", nil)
	if code != 200 {
		t.Fatalf("get: %d %v", code, resp)
	}
	md := resp["vector"].(map[string]any)["metadata"].(map[string]any)
	if md["year"] != float64(2024) || md["score"] != 0.5 || md["draft"] != false || md["title"] != "a" {
		t.Fatalf("metadata came back as %#v", md)
	}
	if tags, _ := md["tags"].([]any); len(tags) != 2 || tags[0] != "go" {
		t.Fatalf("tags came back as %#v", md["tags"])
	}
	ids := func(body map[string]any) []any {
		t.Helper()
		body["tenant_id"], body["query"], body["top_k"] = "docs", []float32{1, 0}, 10
		code, resp := doJSON(t, h, "POST", "/v1/search", body)
		if code != 200 {
			t.Fatalf("search %v: %d %v", body, code, resp)
		}
		var out []any
		for _, m := range resp["matches"].([]any) {
			out = append(out, m.(map[string]any)["id"])
		}
		return out
	}
	for _, c := range []struct {
		body map[string]any
		want string
	}{
		{map[string]any{"filters": map[string]any{"tags": "db"}}, "[1]"},
		{map[string]any{"filters": map[string]any{"draft": true}}, "[2]"},
		{map[string]any{"filters": map[string]any{"year": 2024}}, "[1]"},
		{map[string]any{"where": []map[string]any{{"key": "year", "op": "lt", "value": 2020}}}, "[2]"},
		{map[string]any{"where": []map[string]any{{"key": "tags", "op": "in", "values": []string{"py", "rust"}}}}, "[2]"},
	} {
		if got := fmt.Sprint(ids(c.body)); got != c.want {
			t.Errorf("search %v: got %s, want %s", c.body, got, c.want)
		}
	}
	for _, bad := range []any{map[string]any{"a": 1}, nil, []any{1, 2}} {
		code, resp := doJSON(t, h, "POST", "/v1/vectors", map[string]any{"tenant_id": "docs", "id": "3", "values": []float32{1, 0}, "metadata": map[string]any{"k": bad}})
		if code != 400 {
			t.Errorf("metadata value %v: %d %v, want 400", bad, code, resp)
		}
	}
}

func TestRESTSearchMaxScore(t *testing.T) {
	h := newTestHandler(t)
	if code, resp := doJSON(t, h, "POST", "/v1/tenants", map[string]any{"tenant_id": "docs", "dim": 2}); code != 200 {
		t.Fatalf("create: %d %v", code, resp)
	}
	for id, v := range map[string][]float32{"near": {1, 0}, "far": {0, 1}} {
		if code, resp := doJSON(t, h, "POST", "/v1/vectors", map[string]any{"tenant_id": "docs", "id": id, "values": v}); code != 200 {
			t.Fatalf("insert %s: %d %v", id, code, resp)
		}
	}
	code, resp := doJSON(t, h, "POST", "/v1/search", map[string]any{"tenant_id": "docs", "query": []float32{1, 0}, "top_k": 10, "max_score": 0.5})
	if code != 200 {
		t.Fatalf("search: %d %v", code, resp)
	}
	if m, _ := resp["matches"].([]any); len(m) != 1 || m[0].(map[string]any)["id"] != "near" {
		t.Fatalf("max_score 0.5 returned %v", resp["matches"])
	}
}

func TestRESTBatchesAndVectors(t *testing.T) {
	h := newTestHandler(t)
	if code, resp := doJSON(t, h, "POST", "/v1/tenants", map[string]any{"tenant_id": "docs", "dim": 2}); code != 200 {
		t.Fatalf("create: %d %v", code, resp)
	}
	for id, v := range map[string][]float32{"a": {1, 0}, "b": {0, 1}} {
		if code, resp := doJSON(t, h, "POST", "/v1/vectors", map[string]any{"tenant_id": "docs", "id": id, "values": v}); code != 200 {
			t.Fatalf("insert %s: %d %v", id, code, resp)
		}
	}

	_, resp := doJSON(t, h, "POST", "/v1/search", map[string]any{"tenant_id": "docs", "query": []float32{1, 0}, "top_k": 1})
	if _, has := resp["matches"].([]any)[0].(map[string]any)["values"]; has {
		t.Fatalf("values without with_vectors: %v", resp)
	}
	_, resp = doJSON(t, h, "POST", "/v1/search", map[string]any{"tenant_id": "docs", "query": []float32{1, 0}, "top_k": 1, "with_vectors": true})
	if v, _ := resp["matches"].([]any)[0].(map[string]any)["values"].([]any); len(v) != 2 || v[0] != float64(1) {
		t.Fatalf("with_vectors: %v", resp)
	}

	code, resp := doJSON(t, h, "POST", "/v1/search:batch", map[string]any{"searches": []map[string]any{
		{"tenant_id": "docs", "query": []float32{1, 0}, "top_k": 1},
		{"tenant_id": "docs", "query": []float32{0, 1}, "top_k": 1},
	}})
	if code != 200 {
		t.Fatalf("batch: %d %v", code, resp)
	}
	results, _ := resp["results"].([]any)
	first := func(i int) any {
		return results[i].(map[string]any)["matches"].([]any)[0].(map[string]any)["id"]
	}
	if len(results) != 2 || first(0) != "a" || first(1) != "b" {
		t.Fatalf("batch results: %v", resp)
	}
	if code, resp := doJSON(t, h, "POST", "/v1/search:batch", map[string]any{"searches": []map[string]any{
		{"tenant_id": "docs", "query": []float32{1, 0}, "top_k": 1, "where": []map[string]any{{"key": "x", "op": "nope"}}},
	}}); code != 400 {
		t.Fatalf("bad op in batch: %d %v", code, resp)
	}

	code, resp = doJSON(t, h, "POST", "/v1/vectors:get", map[string]any{"tenant_id": "docs", "ids": []string{"b", "zzz", "a"}})
	if code != 200 {
		t.Fatalf("get batch: %d %v", code, resp)
	}
	vecs, _ := resp["vectors"].([]any)
	if len(vecs) != 2 || vecs[0].(map[string]any)["id"] != "b" || fmt.Sprint(resp["missing"]) != "[zzz]" {
		t.Fatalf("get batch: %v", resp)
	}
}

func TestRESTListAndDeleteByFilter(t *testing.T) {
	h := newTestHandler(t)
	if code, resp := doJSON(t, h, "POST", "/v1/tenants", map[string]any{"tenant_id": "docs", "dim": 2}); code != 200 {
		t.Fatalf("create: %d %v", code, resp)
	}
	for i, id := range []string{"1", "2", "3"} {
		md := map[string]any{"year": 2023 + i}
		if code, resp := doJSON(t, h, "POST", "/v1/vectors", map[string]any{"tenant_id": "docs", "id": id, "values": []float32{1, float32(i)}, "metadata": md}); code != 200 {
			t.Fatalf("insert %s: %d %v", id, code, resp)
		}
	}
	where := []map[string]any{{"key": "year", "op": "gte", "value": 2024}}
	code, resp := doJSON(t, h, "POST", "/v1/vectors:list", map[string]any{"tenant_id": "docs", "where": where, "page_size": 1})
	if code != 200 || fmt.Sprint(resp["ids"]) != "[2]" || resp["next_page_token"] != "3" {
		t.Fatalf("list page 1: %d %v", code, resp)
	}
	code, resp = doJSON(t, h, "POST", "/v1/vectors:list", map[string]any{"tenant_id": "docs", "where": where, "page_token": "3"})
	if code != 200 || fmt.Sprint(resp["ids"]) != "[3]" {
		t.Fatalf("list page 2: %d %v", code, resp)
	}
	if code, resp := doJSON(t, h, "POST", "/v1/vectors:delete", map[string]any{"tenant_id": "docs"}); code != 400 {
		t.Fatalf("delete without filter: %d %v, want 400", code, resp)
	}
	code, resp = doJSON(t, h, "POST", "/v1/vectors:delete", map[string]any{"tenant_id": "docs", "where": where})
	if code != 200 || fmt.Sprint(resp["deleted"]) != "2" {
		t.Fatalf("delete: %d %v", code, resp)
	}
}

func TestRESTTextAndSparse(t *testing.T) {
	h := newTestHandler(t)
	if code, resp := doJSON(t, h, "POST", "/v1/tenants", map[string]any{"tenant_id": "docs", "dim": 2}); code != 200 {
		t.Fatalf("create: %d %v", code, resp)
	}
	vecs := []map[string]any{
		{"id": "a", "values": []float32{1, 0}, "text": "raft leader election", "sparse": map[string]any{"indices": []int{3}, "values": []float32{1}}},
		{"id": "b", "values": []float32{0, 1}, "text": "pasta"},
	}
	if code, resp := doJSON(t, h, "POST", "/v1/vectors:batch", map[string]any{"tenant_id": "docs", "vectors": vecs}); code != 200 {
		t.Fatalf("batch: %d %v", code, resp)
	}
	code, resp := doJSON(t, h, "POST", "/v1/search", map[string]any{"tenant_id": "docs", "text_query": "election", "top_k": 5})
	if m, _ := resp["matches"].([]any); code != 200 || len(m) != 1 || m[0].(map[string]any)["id"] != "a" {
		t.Fatalf("text search: %d %v", code, resp)
	}
	code, resp = doJSON(t, h, "POST", "/v1/search", map[string]any{"tenant_id": "docs", "sparse_query": map[string]any{"indices": []int{3}, "values": []float32{2}}, "top_k": 5})
	if m, _ := resp["matches"].([]any); code != 200 || len(m) != 1 {
		t.Fatalf("sparse search: %d %v", code, resp)
	}
	code, resp = doJSON(t, h, "GET", "/v1/vectors/a?tenant_id=docs", nil)
	v, _ := resp["vector"].(map[string]any)
	if code != 200 || v["text"] != "raft leader election" || v["sparse"] == nil {
		t.Fatalf("get: %d %v", code, resp)
	}
	code, resp = doJSON(t, h, "GET", "/v1/vectors/b?tenant_id=docs", nil)
	if v, _ := resp["vector"].(map[string]any); code != 200 || v["sparse"] != nil {
		t.Fatalf("get without sparse should omit it: %d %v", code, resp)
	}
}

func TestRESTGroupBy(t *testing.T) {
	h := newTestHandler(t)
	if code, resp := doJSON(t, h, "POST", "/v1/tenants", map[string]any{"tenant_id": "g", "dim": 2}); code != 200 {
		t.Fatalf("create: %d %v", code, resp)
	}
	vecs := []map[string]any{
		{"id": "1", "values": []float32{1, 0}, "metadata": map[string]any{"doc": "a"}},
		{"id": "2", "values": []float32{1, 0.1}, "metadata": map[string]any{"doc": "a"}},
		{"id": "3", "values": []float32{0, 1}, "metadata": map[string]any{"doc": "b"}},
	}
	if code, resp := doJSON(t, h, "POST", "/v1/vectors:batch", map[string]any{"tenant_id": "g", "vectors": vecs}); code != 200 {
		t.Fatalf("batch: %d %v", code, resp)
	}
	code, resp := doJSON(t, h, "POST", "/v1/search", map[string]any{"tenant_id": "g", "query": []float32{1, 0}, "top_k": 5, "group_by": "doc", "group_size": 5})
	groups, _ := resp["groups"].([]any)
	if code != 200 || len(groups) != 2 || groups[0].(map[string]any)["key"] != "a" || len(groups[0].(map[string]any)["matches"].([]any)) != 2 {
		t.Fatalf("group_by: %d %v", code, resp)
	}
	code, resp = doJSON(t, h, "POST", "/v1/search", map[string]any{"tenant_id": "g", "query": []float32{1, 0}, "top_k": 1})
	if _, has := resp["groups"]; code != 200 || has {
		t.Fatalf("plain search should not carry groups: %d %v", code, resp)
	}
}

func TestRESTNamedVectors(t *testing.T) {
	h := newTestHandler(t)
	if code, resp := doJSON(t, h, "POST", "/v1/tenants", map[string]any{"tenant_id": "n", "dim": 2}); code != 200 {
		t.Fatalf("create: %d %v", code, resp)
	}
	vecs := []map[string]any{
		{"id": "a", "values": []float32{1, 0}, "named_vectors": map[string]any{"title": []float32{1, 0, 0}}},
		{"id": "b", "values": []float32{0, 1}, "named_vectors": map[string]any{"title": []float32{0, 0, 1}}},
	}
	if code, resp := doJSON(t, h, "POST", "/v1/vectors:batch", map[string]any{"tenant_id": "n", "vectors": vecs}); code != 200 {
		t.Fatalf("batch: %d %v", code, resp)
	}
	code, resp := doJSON(t, h, "POST", "/v1/search", map[string]any{"tenant_id": "n", "query": []float32{0, 0, 1}, "vector_name": "title", "top_k": 1})
	if m, _ := resp["matches"].([]any); code != 200 || len(m) != 1 || m[0].(map[string]any)["id"] != "b" {
		t.Fatalf("named search: %d %v", code, resp)
	}
	code, resp = doJSON(t, h, "GET", "/v1/vectors/a?tenant_id=n", nil)
	v, _ := resp["vector"].(map[string]any)
	nv, _ := v["named_vectors"].(map[string]any)
	if code != 200 || len(nv["title"].([]any)) != 3 {
		t.Fatalf("get: %d %v", code, resp)
	}
}

func TestConditionalRESTUpsertRejectsStaleSequence(t *testing.T) {
	h := newTestHandler(t)
	body := map[string]any{"id": "conditional", "values": []float32{1, 2, 3, 4}}
	if code, resp := doJSON(t, h, "POST", "/v1/vectors", body); code != 200 {
		t.Fatalf("insert: %d %v", code, resp)
	}
	code, resp := doJSON(t, h, "GET", "/v1/vectors/conditional", nil)
	if code != 200 || resp["sequence"] != float64(1) {
		t.Fatalf("get: %d %v", code, resp)
	}
	body["if_sequence"] = resp["sequence"]
	body["values"] = []float32{2, 3, 4, 5}
	if code, resp := doJSON(t, h, "POST", "/v1/vectors", body); code != 200 {
		t.Fatalf("conditional insert: %d %v", code, resp)
	}
	body["values"] = []float32{3, 4, 5, 6}
	if code, resp := doJSON(t, h, "POST", "/v1/vectors", body); code != 409 {
		t.Fatalf("stale conditional insert: %d %v", code, resp)
	}
	_, resp = doJSON(t, h, "GET", "/v1/vectors/conditional", nil)
	if resp["sequence"] != float64(2) {
		t.Fatalf("stale insert changed the sequence: %v", resp)
	}
}

func TestBatchWriteOutcomeIsExposedInREST(t *testing.T) {
	w := httptest.NewRecorder()
	err := writeoutcome.WithInfo(status.Error(codes.Aborted, "batch incomplete"),
		writeoutcome.BatchIncomplete, map[string]string{"confirmed": "1", "unknown": "1", "confirmed_indices": "0"})
	writeResult(w, nil, err)
	var resp struct {
		Code    string            `json:"code"`
		Outcome map[string]string `json:"batch_outcome"`
	}
	if err := json.Unmarshal(w.Body.Bytes(), &resp); err != nil {
		t.Fatal(err)
	}
	if w.Code != http.StatusConflict || resp.Code != "ABORTED" ||
		resp.Outcome["confirmed"] != "1" || resp.Outcome["unknown"] != "1" || resp.Outcome["confirmed_indices"] != "0" {
		t.Fatalf("unexpected REST error: %d %s", w.Code, w.Body.String())
	}
}

func TestListRejectsOutOfRangePageSize(t *testing.T) {
	h := newTestHandler(t)
	for _, size := range []string{"-1", "2147483648", "4294967297"} {
		w := httptest.NewRecorder()
		h.ServeHTTP(w, httptest.NewRequest(http.MethodGet, "/v1/vectors?page_size="+size, nil))
		if w.Code != http.StatusBadRequest {
			t.Fatalf("page_size %s: got %d, want %d", size, w.Code, http.StatusBadRequest)
		}
	}
}
