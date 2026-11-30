// Package auth checks API keys. Each key is allowed a list of tenants ("*"
// for all of them) and may be an admin key, which is needed to create,
// delete and re-quota tenants and to issue keys. Keys come from the keys
// file or NUCLADB_API_KEY, or are issued at runtime (see Issue).
package auth

import (
	"context"
	"crypto/subtle"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"slices"
	"strings"
	"sync"
	"time"

	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/metadata"
	"google.golang.org/grpc/status"
	"google.golang.org/grpc/tap"
)

var (
	ErrNoKey     = errors.New("auth: missing or unknown API key")
	ErrForbidden = errors.New("auth: API key not allowed here")
	// ErrKeyExpired wraps ErrNoKey, so it is still Unauthenticated.
	ErrKeyExpired = fmt.Errorf("%w: this one expired", ErrNoKey)
)

// Key is one entry in the keys file.
type Key struct {
	Key     string   `json:"key"`
	Tenants []string `json:"tenants"` // "*" allows every tenant
	Admin   bool     `json:"admin"`
}

// Keys is the loaded keys file plus any issued keys.
type Keys struct {
	keys []Key // from the keys file; never changes

	// Writers (Issue, Revoke, DropTenant) hold wmu while they save, and mu
	// only to swap in the new map, so checks never wait on a slow save.
	wmu         sync.Mutex
	mu          sync.RWMutex
	replica     KeyReplica
	keyRevision uint64
	store       Store             // where issued keys are saved
	issued      map[string]Issued // by Issued.Hash; nil until IssuedIn
}

// Load reads a JSON array of Key from path.
func Load(path string) (*Keys, error) {
	b, err := os.ReadFile(path)
	if err != nil {
		return nil, err
	}
	var keys []Key
	if err := json.Unmarshal(b, &keys); err != nil {
		return nil, fmt.Errorf("auth: %s: %w", path, err)
	}
	loaded, err := New(keys)
	if err != nil {
		return nil, fmt.Errorf("auth: %s: %w", path, err)
	}
	return loaded, nil
}

// New validates and constructs an in-memory key set.
func New(keys []Key) (*Keys, error) {
	seen := make(map[string]struct{}, len(keys))
	cloned := make([]Key, len(keys))
	for i, k := range keys {
		if len(k.Key) < 16 {
			return nil, fmt.Errorf("key number %d (counting from 1) is shorter than 16 characters", i+1)
		}
		if _, duplicate := seen[k.Key]; duplicate {
			return nil, fmt.Errorf("key number %d (counting from 1) repeats an earlier key", i+1)
		}
		seen[k.Key] = struct{}{}
		cloned[i] = k
		cloned[i].Tenants = append([]string(nil), k.Tenants...)
	}
	return &Keys{keys: cloned}, nil
}

// Allow reports whether the key in ctx may use tenant, and admin calls if
// admin is set. An empty tenant is the default tenant.
func (k *Keys) Allow(ctx context.Context, tenant string, admin bool) error {
	found, err := k.lookup(ctx)
	if err != nil {
		return err
	}
	if admin && !found.Admin {
		return fmt.Errorf("%w: this call needs an admin key", ErrForbidden)
	}
	if tenant == "" {
		tenant = "default"
	}
	if !admin && !slices.Contains(found.Tenants, "*") && !slices.Contains(found.Tenants, tenant) {
		return fmt.Errorf("%w: it covers tenants %s, not %q", ErrForbidden, strings.Join(found.Tenants, ", "), tenant)
	}
	return nil
}

// Known reports ErrNoKey unless ctx carries a valid key. Servers call it
// before reading a request body, so a caller without a key can't make the
// server buffer or decode anything.
func (k *Keys) Known(ctx context.Context) error {
	_, err := k.lookup(ctx)
	return err
}

// lookup returns ctx's key, ErrKeyExpired for an issued key past its
// expiry, or ErrNoKey.
func (k *Keys) lookup(ctx context.Context) (*Key, error) {
	given, _ := ctx.Value(ctxKey{}).(string)
	if given == "" {
		return nil, ErrNoKey
	}
	var found *Key
	for i := range k.keys {
		// Compare every key in constant time so timing doesn't leak how
		// much of one matched.
		if subtle.ConstantTimeCompare([]byte(k.keys[i].Key), []byte(given)) == 1 {
			found = &k.keys[i]
		}
	}
	if found == nil && isIssuedToken(given) {
		// Issued keys are looked up by hash, which leaks nothing useful
		// about the key through timing.
		k.mu.RLock()
		is, ok := k.issued[hashKey(given)]
		k.mu.RUnlock()
		if ok && is.expired(time.Now()) {
			return nil, ErrKeyExpired
		}
		if ok {
			found = &Key{Tenants: is.Tenants, Admin: is.Admin}
		}
	}
	if found == nil {
		return nil, ErrNoKey
	}
	return found, nil
}

type ctxKey struct{}

// WithKey returns ctx carrying the caller's API key.
func WithKey(ctx context.Context, key string) context.Context {
	return context.WithValue(ctx, ctxKey{}, key)
}

// KeyFrom returns the API key WithKey put in ctx, or "".
func KeyFrom(ctx context.Context) string {
	key, _ := ctx.Value(ctxKey{}).(string)
	return key
}

// FromHeader takes the key from an "Authorization: Bearer <key>" or
// "X-API-Key: <key>" header value pair.
func FromHeader(authorization, apiKey string) string {
	if k, ok := strings.CutPrefix(authorization, "Bearer "); ok {
		return k
	}
	return apiKey
}

// UnaryServerInterceptor moves the key from gRPC metadata into the context.
func UnaryServerInterceptor() grpc.UnaryServerInterceptor {
	return func(ctx context.Context, req any, info *grpc.UnaryServerInfo, handler grpc.UnaryHandler) (any, error) {
		md, _ := metadata.FromIncomingContext(ctx)
		first := func(name string) string {
			if v := md.Get(name); len(v) > 0 {
				return v[0]
			}
			return ""
		}
		return handler(WithKey(ctx, FromHeader(first("authorization"), first("x-api-key"))), req)
	}
}

// TapHandle refuses a gRPC call whose metadata carries no valid key,
// before its message is read off the wire. The health service stays open
// for load balancers.
func TapHandle(keys *Keys) tap.ServerInHandle {
	return func(ctx context.Context, info *tap.Info) (context.Context, error) {
		if strings.HasPrefix(info.FullMethodName, "/grpc.health.v1.Health/") {
			return ctx, nil
		}
		first := func(name string) string {
			if v := info.Header.Get(name); len(v) > 0 {
				return v[0]
			}
			return ""
		}
		if err := keys.Known(WithKey(ctx, FromHeader(first("authorization"), first("x-api-key")))); err != nil {
			return nil, status.Error(codes.Unauthenticated, strings.TrimPrefix(err.Error(), "auth: "))
		}
		return ctx, nil
	}
}

// Bearer sends an API key on every RPC, for server-to-server clients
// (grpc.WithPerRPCCredentials(auth.Bearer(key))).
type Bearer string

func (b Bearer) GetRequestMetadata(context.Context, ...string) (map[string]string, error) {
	return map[string]string{"authorization": "Bearer " + string(b)}, nil
}

// RequireTransportSecurity is false so a key also works on a plaintext
// localhost link; over a network, pair it with TLS.
func (Bearer) RequireTransportSecurity() bool { return false }
