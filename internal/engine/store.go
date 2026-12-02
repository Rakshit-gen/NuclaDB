package engine

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log"
	"math"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"sync/atomic"
	"time"
	"unicode"

	"golang.org/x/time/rate"

	"github.com/Rakshit-gen/nucladb/internal/index/hnsw"
)

// DefaultTenant is the reserved tenant id used when a caller supplies an
// empty tenant_id, so existing single-tenant callers need no changes.
const DefaultTenant = "default"

var (
	ErrTenantExists    = errors.New("engine: tenant already exists")
	ErrTenantNotFound  = errors.New("engine: tenant not found")
	ErrQuotaExceeded   = errors.New("engine: tenant storage quota exceeded")
	ErrRateLimited     = errors.New("engine: tenant request rate limit exceeded")
	ErrBatchTooLarge   = errors.New("engine: batch is larger than the tenant's rate limit allows in one request")
	ErrInvalidTenantID = errors.New("engine: tenant_id must be 1-128 characters, not start with a dot, and have no path separators or control characters")
	ErrDefaultTenant   = errors.New("engine: the default tenant can't be deleted")
	ErrInvalidQuota    = errors.New("engine: quota values must be finite and non-negative")
	ErrStoreClosed     = errors.New("engine: store is closed")
	ErrDataDirLocked   = errors.New("engine: data directory locked")
)

// Quota bounds one tenant's resource usage. A zero value for either field
// means unlimited — this is what the auto-provisioned DefaultTenant gets,
// so single-tenant usage is never quota-limited.
type Quota struct {
	MaxVectors int64   // 0 = unlimited
	MaxQPS     float64 // 0 = unlimited
}

type tenant struct {
	engine *Engine
	cfg    hnsw.Config            // this tenant's dimension, metric and HNSW settings
	fsync  string                 // "always" or "interval", see IndexSpec
	limits atomic.Pointer[limits] // swapped whole by SetQuota
	// reserved counts new vectors whose inserts passed the quota check but
	// haven't finished yet, so concurrent inserts can't all squeeze past
	// the same headroom.
	reserved atomic.Int64

	// use is read-locked by every call using engine, so CloseIdle can only
	// close an engine nobody is in the middle of using.
	use      sync.RWMutex
	lastUsed atomic.Int64 // unix nanos
	pinned   atomic.Bool  // handed out by Store.Engine, never closed while idle
	idleLen  int          // Len when CloseIdle closed it, for AllStats
	openErr  string       // why the last open failed, "" if it didn't; guarded by Store.mu
}

// Store manages multiple tenant-isolated Engines under one root directory:
// each tenant gets its own subdirectory, and therefore its own graph, WAL,
// and snapshot files, completely isolated from every other tenant's data.
// A per-tenant token-bucket rate limiter and vector-count quota are
// enforced before any mutating or search call reaches that tenant's
// Engine.
type Store struct {
	mu      sync.RWMutex
	rootDir string
	cfg     hnsw.Config
	tenants map[string]*tenant

	exactFilterLimit int          // 0 = engine default
	walRetention     int64        // protected by mu; see Engine.SetWALRetention
	maxDim           atomic.Int64 // 0 = DefaultMaxDim
	forceSync        bool         // protected by mu
	fsyncInterval    atomic.Int64 // nanoseconds; 0 = DefaultFsyncInterval
	closed           atomic.Bool
	lock             *os.File // held while open; see lockDir
}

// RequireSynchronousWAL enables durable replication even for stores
// opened from older cluster data configured with interval syncing.
func (s *Store) RequireSynchronousWAL() error {
	s.mu.Lock()
	defer s.mu.Unlock()
	for _, t := range s.tenants {
		if t.engine == nil {
			continue
		}
		e := t.engine
		e.mu.Lock()
		err := e.w.RequireSync()
		if err == nil {
			e.syncEvery = 0
		}
		e.mu.Unlock()
		if err != nil {
			return err
		}
	}
	s.forceSync = true
	return nil
}

// SetFsyncInterval sets how often "interval" tenants fsync. Tenants that
// are already open keep the interval they opened with.
func (s *Store) SetFsyncInterval(d time.Duration) { s.fsyncInterval.Store(int64(d)) }

// FsyncInterval is how often "interval" tenants fsync.
func (s *Store) FsyncInterval() time.Duration {
	if d := s.fsyncInterval.Load(); d > 0 {
		return time.Duration(d)
	}
	return DefaultFsyncInterval
}

// SetMaxDim sets the largest dimension a new tenant may have.
func (s *Store) SetMaxDim(n int) { s.maxDim.Store(int64(n)) }

// MaxDim is the largest dimension a new tenant may have.
func (s *Store) MaxDim() int {
	if n := s.maxDim.Load(); n > 0 {
		return int(n)
	}
	return DefaultMaxDim
}

// SetWALRetention sets how many bytes of rotated-out WAL every tenant
// keeps for replicas catching up (see Engine.SetWALRetention), including
// tenants opened later.
func (s *Store) SetWALRetention(n int64) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.walRetention = n
	for _, t := range s.tenants {
		t.use.RLock()
		if t.engine != nil {
			t.engine.SetWALRetention(n)
		}
		t.use.RUnlock()
	}
}

// SetExactFilterLimit sets every tenant's exact filter limit (see
// Engine.SetExactFilterLimit), including tenants opened later.
func (s *Store) SetExactFilterLimit(n int) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.exactFilterLimit = n
	for _, t := range s.tenants {
		t.use.RLock()
		if t.engine != nil {
			t.engine.SetExactFilterLimit(n)
		}
		t.use.RUnlock()
	}
}

// OpenStore discovers existing tenant subdirectories under rootDir (each
// one reopened lazily, on first use) and returns a Store ready to serve
// them, plus accept newly created tenants. cfg holds the HNSW settings for
// every tenant, and the default dimension and metric for tenants created
// without their own (see CreateTenantWithIndex).
func OpenStore(rootDir string, cfg hnsw.Config) (*Store, error) {
	if err := checkPQMetric(cfg); err != nil {
		return nil, err
	}
	if err := os.MkdirAll(rootDir, 0o755); err != nil {
		return nil, err
	}
	lock, err := lockDir(rootDir)
	if err != nil {
		return nil, err
	}
	s, err := openStoreLocked(rootDir, cfg)
	if err != nil {
		if lock != nil {
			_ = lock.Close()
		}
		return nil, err
	}
	s.lock = lock
	return s, nil
}

func openStoreLocked(rootDir string, cfg hnsw.Config) (*Store, error) {
	if err := migrateLegacyDefault(rootDir, cfg); err != nil {
		return nil, err
	}
	entries, err := os.ReadDir(rootDir)
	if err != nil {
		return nil, err
	}

	s := &Store{rootDir: rootDir, cfg: cfg, tenants: make(map[string]*tenant)}
	foundDefault := false
	for _, e := range entries {
		if !e.IsDir() || strings.HasPrefix(e.Name(), ".deleted-") || !isTenantDir(filepath.Join(rootDir, e.Name())) {
			continue
		}
		dir := filepath.Join(rootDir, e.Name())
		quota, err := loadQuota(dir)
		if err != nil {
			return nil, err
		}
		if err := validateQuota(quota); err != nil {
			return nil, fmt.Errorf("%s: %w", filepath.Join(dir, quotaFile), err)
		}
		tcfg, fsync, err := loadIndex(dir, cfg)
		if err != nil {
			return nil, err
		}
		s.tenants[e.Name()] = newTenant(quota, tcfg)
		s.tenants[e.Name()].fsync = fsync
		if e.Name() == DefaultTenant {
			foundDefault = true
		}
	}
	if !foundDefault {
		if err := s.createTenantLocked(DefaultTenant, Quota{}, cfg, "always"); err != nil {
			return nil, err
		}
	}
	return s, nil
}

// migrateLegacyDefault moves the original single-tenant root-level files
// into the default tenant directory. It is restartable after a partial move.
func migrateLegacyDefault(rootDir string, cfg hnsw.Config) error {
	dir := filepath.Join(rootDir, DefaultTenant)
	legacyExists := false
	for _, name := range []string{snapshotFile, metadataFile, walFile} {
		if _, err := os.Stat(filepath.Join(rootDir, name)); err == nil {
			legacyExists = true
		} else if !errors.Is(err, os.ErrNotExist) {
			return err
		}
	}
	_, quotaErr := os.Stat(filepath.Join(dir, quotaFile))
	finished := quotaErr == nil
	if quotaErr != nil && !errors.Is(quotaErr, os.ErrNotExist) {
		return quotaErr
	}
	if !legacyExists && finished {
		return nil
	}
	// A previous migration may have moved all root files before failing to
	// write quota.json. Finish that partial migration on the next startup.
	partial := !finished && isTenantDir(dir)
	if !legacyExists && !partial {
		return nil
	}
	if legacyExists && finished {
		return fmt.Errorf("engine: both legacy root data and a default tenant exist")
	}
	if err := os.MkdirAll(dir, 0o755); err != nil {
		return err
	}
	for _, name := range []string{snapshotFile, metadataFile, walFile} {
		src, dst := filepath.Join(rootDir, name), filepath.Join(dir, name)
		if _, err := os.Stat(src); errors.Is(err, os.ErrNotExist) {
			continue
		} else if err != nil {
			return err
		}
		if _, err := os.Stat(dst); err == nil {
			return fmt.Errorf("engine: legacy migration destination already exists: %s", dst)
		}
		if err := os.Rename(src, dst); err != nil {
			return err
		}
	}
	cfg.PQ, cfg.SQ = false, false // root data predates pq and sq8
	if err := saveIndex(dir, cfg, "always"); err != nil {
		return err
	}
	if err := saveQuota(dir, Quota{}); err != nil {
		return err
	}
	return syncDir(rootDir)
}

// isTenantDir reports whether dir holds a tenant's files. Every tenant gets
// quota.json when it's created; wal.log covers tenants from before that.
// Anything else under the root (lost+found, a backup copy) is ignored.
func isTenantDir(dir string) bool {
	for _, f := range []string{quotaFile, walFile} {
		if _, err := os.Stat(filepath.Join(dir, f)); err == nil {
			return true
		}
	}
	return false
}

// ValidTenantID reports whether id can name a tenant.
func ValidTenantID(id string) bool { return validTenantID(id) }

func validTenantID(id string) bool {
	// A leading dot would collide with temp and .deleted- directories, "*"
	// is the all-tenants wildcard in API keys, and api_keys.json is the
	// issued key list kept in the same data directory.
	if !filepath.IsLocal(id) || strings.ContainsAny(id, "/\\") || len(id) > 128 || strings.HasPrefix(id, ".") || id == "*" || id == "api_keys.json" || filepath.Base(id) != id {
		return false
	}
	for _, r := range id {
		if unicode.IsControl(r) {
			return false
		}
	}
	return true
}

// CreateTenant provisions a new, empty tenant with the given quota. It is
// an error to create a tenant id that already exists — use quota (0,0)
// for "unlimited" if that's genuinely intended, rather than relying on an
// implicit default.
func (s *Store) CreateTenant(tenantID string, quota Quota) error {
	return s.CreateTenantWithIndex(tenantID, quota, IndexSpec{})
}

// IndexSpec picks a tenant's vector dimension, metric and index kind at
// creation. A zero Dim or empty Metric or Index takes the store's default.
type IndexSpec struct {
	Dim    int
	Metric string // "cosine", "l2" or "dot"
	Index  string // "hnsw", "pq" or "sq8"
	// Fsync is "always" (every write is on disk before it's confirmed, the
	// default) or "interval" (fsync every Store.FsyncInterval; a crash can
	// lose writes confirmed in that window).
	Fsync string
}

// DefaultFsyncInterval is how often an "interval" tenant's log is fsynced.
const DefaultFsyncInterval = 10 * time.Millisecond

// ErrBadIndexSpec is returned for a negative dimension, an unknown metric
// or index kind, or a pq or sq8 index with the dot metric.
var ErrBadIndexSpec = errors.New("engine: bad index settings")

// DefaultMaxDim is the largest vector dimension a tenant may have unless
// the server sets another with SetMaxDim. The largest common embedding
// models produce 4,096 numbers.
const DefaultMaxDim = 8192

// CreateTenantWithIndex is CreateTenant with the tenant's own dimension and
// metric. They're fixed for the tenant's life: the graph's links depend on
// the metric, and every stored vector has the dimension.
func (s *Store) CreateTenantWithIndex(tenantID string, quota Quota, spec IndexSpec) error {
	if s.closed.Load() {
		return ErrStoreClosed
	}
	if err := validateQuota(quota); err != nil {
		return err
	}
	if !validTenantID(tenantID) {
		return ErrInvalidTenantID
	}
	cfg := s.cfg
	if spec.Dim < 0 {
		return fmt.Errorf("%w: dim must be positive, got %d", ErrBadIndexSpec, spec.Dim)
	}
	if spec.Dim > 0 {
		cfg.Dim = spec.Dim
	}
	if max := s.MaxDim(); cfg.Dim > max {
		return fmt.Errorf("%w: dim %d is over this server's limit of %d (nucladbd -max-dim)", ErrBadIndexSpec, cfg.Dim, max)
	}
	if spec.Metric != "" {
		m, ok := hnsw.MetricByName(spec.Metric)
		if !ok {
			return fmt.Errorf("%w: metric %q isn't one of cosine, l2 or dot", ErrBadIndexSpec, spec.Metric)
		}
		cfg.Metric = m
	}
	switch spec.Index {
	case "":
	case "hnsw", "pq", "sq8":
		cfg.PQ, cfg.SQ = spec.Index == "pq", spec.Index == "sq8"
	default:
		return fmt.Errorf("%w: index %q isn't one of hnsw, sq8 or pq", ErrBadIndexSpec, spec.Index)
	}
	if err := checkPQMetric(cfg); err != nil {
		return err
	}
	fsync := spec.Fsync
	switch fsync {
	case "":
		fsync = "always"
	case "always", "interval":
	default:
		return fmt.Errorf("%w: fsync %q isn't always or interval", ErrBadIndexSpec, spec.Fsync)
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.closed.Load() {
		return ErrStoreClosed
	}
	if _, exists := s.tenants[tenantID]; exists {
		return ErrTenantExists
	}
	return s.createTenantLocked(tenantID, quota, cfg, fsync)
}

// createTenantLocked registers tenantID with quota but does not open its
// Engine. That happens lazily on first access via acquire, so
// provisioning many tenants up front doesn't hold many open WAL file
// handles for ones that see no traffic.
func (s *Store) createTenantLocked(tenantID string, quota Quota, cfg hnsw.Config, fsync string) error {
	root, err := os.OpenRoot(s.rootDir)
	if err != nil {
		return err
	}
	defer root.Close()
	if err := root.Mkdir(tenantID, 0o755); err != nil && !errors.Is(err, os.ErrExist) {
		return err
	}
	info, err := root.Lstat(tenantID)
	if err != nil {
		return err
	}
	if !info.IsDir() {
		return ErrInvalidTenantID
	}
	dir, err := root.OpenRoot(tenantID)
	if err != nil {
		return err
	}
	defer dir.Close()
	if err := saveIndexRoot(dir, cfg, fsync); err != nil {
		return err
	}
	if err := syncRoot(root); err != nil {
		return err
	}
	// quota.json last: it marks the directory as a finished tenant.
	if err := saveQuotaRoot(dir, quota); err != nil {
		return err
	}
	s.tenants[tenantID] = newTenant(quota, cfg)
	s.tenants[tenantID].fsync = fsync
	return nil
}

// checkPQMetric refuses a pq or sq8 index with the dot metric: their codes
// rank by L2 distance, which matches cosine on unit vectors but not dot
// products.
func checkPQMetric(cfg hnsw.Config) error {
	if (cfg.PQ || cfg.SQ) && cfg.Metric != nil && cfg.Metric.Name() == "dot" {
		return fmt.Errorf("%w: the %s index needs the cosine or l2 metric, not dot", ErrBadIndexSpec, indexName(cfg))
	}
	return nil
}

// index.json records a tenant's dimension, metric and index kind. A tenant
// from before it existed uses the store's dimension and metric with an
// HNSW index, as does one whose file has no index kind.
const indexFile = "index.json"

type indexJSON struct {
	Dim    int    `json:"dim"`
	Metric string `json:"metric"`
	Index  string `json:"index,omitempty"`
	Fsync  string `json:"fsync,omitempty"` // "" before 0.4 means always
}

func loadIndex(dir string, def hnsw.Config) (hnsw.Config, string, error) {
	def.PQ, def.SQ = false, false
	b, err := os.ReadFile(filepath.Join(dir, indexFile))
	if errors.Is(err, os.ErrNotExist) {
		return def, "always", nil
	}
	if err != nil {
		return def, "", err
	}
	var ij indexJSON
	if err := json.Unmarshal(b, &ij); err != nil {
		return def, "", err
	}
	fsync := ij.Fsync
	if fsync == "" {
		fsync = "always"
	}
	m, ok := hnsw.MetricByName(ij.Metric)
	cfg := def
	cfg.Dim, cfg.Metric, cfg.PQ, cfg.SQ = ij.Dim, m, ij.Index == "pq", ij.Index == "sq8"
	if !ok || ij.Dim <= 0 || (ij.Index != "" && ij.Index != "hnsw" && ij.Index != "pq" && ij.Index != "sq8") || checkPQMetric(cfg) != nil || (fsync != "always" && fsync != "interval") {
		return def, "", fmt.Errorf("%s: %w", filepath.Join(dir, indexFile), ErrBadIndexSpec)
	}
	return cfg, fsync, nil
}

func saveIndex(dir string, cfg hnsw.Config, fsync string) error {
	root, err := os.OpenRoot(dir)
	if err != nil {
		return err
	}
	defer root.Close()
	return saveIndexRoot(root, cfg, fsync)
}

func saveIndexRoot(root *os.Root, cfg hnsw.Config, fsync string) error {
	name := "cosine"
	if cfg.Metric != nil {
		name = cfg.Metric.Name()
	}
	if fsync == "always" {
		fsync = "" // keeps the file readable by older versions
	}
	b, err := json.Marshal(indexJSON{Dim: cfg.Dim, Metric: name, Index: indexName(cfg), Fsync: fsync})
	if err != nil {
		return err
	}
	return writeRootFileAtomic(root, indexFile, b)
}

// IndexOf returns tenantID's dimension and metric name without opening it.
func (s *Store) IndexOf(tenantID string) (IndexSpec, error) {
	if tenantID == "" {
		tenantID = DefaultTenant
	}
	s.mu.RLock()
	defer s.mu.RUnlock()
	t, ok := s.tenants[tenantID]
	if !ok {
		return IndexSpec{}, ErrTenantNotFound
	}
	return t.spec(), nil
}

func (t *tenant) spec() IndexSpec {
	name := "cosine"
	if t.cfg.Metric != nil {
		name = t.cfg.Metric.Name()
	}
	return IndexSpec{Dim: t.cfg.Dim, Metric: name, Index: indexName(t.cfg), Fsync: t.fsync}
}

func indexName(cfg hnsw.Config) string {
	switch {
	case cfg.PQ:
		return "pq"
	case cfg.SQ:
		return "sq8"
	}
	return "hnsw"
}

// allow takes n tokens from the tenant's rate limiter, so a batch of n
// vectors costs the same as n single inserts. Callers check fitsBurst first,
// so a batch bigger than the whole bucket is never silently undercharged.
func (t *tenant) allow(n int) bool {
	lim := t.limits.Load().limiter
	if lim == nil {
		return true
	}
	return lim.AllowN(time.Now(), max(n, 1))
}

// fitsBurst is ErrBatchTooLarge if a batch of n could never pass allow,
// because it is bigger than the tenant's whole bucket. Retrying would never
// help, so it isn't reported as a rate limit.
func (t *tenant) fitsBurst(n int) error {
	if lim := t.limits.Load().limiter; lim != nil && n > lim.Burst() {
		return fmt.Errorf("%w: %d vectors, this tenant takes at most %d per request", ErrBatchTooLarge, n, lim.Burst())
	}
	return nil
}

func validateQuota(q Quota) error {
	if q.MaxVectors < 0 || q.MaxQPS < 0 || math.IsNaN(q.MaxQPS) || math.IsInf(q.MaxQPS, 0) {
		return ErrInvalidQuota
	}
	return nil
}

type limits struct {
	quota   Quota
	limiter *rate.Limiter // nil when MaxQPS == 0 (unlimited)
}

func newLimits(quota Quota) *limits {
	l := &limits{quota: quota}
	if quota.MaxQPS > 0 {
		l.limiter = rate.NewLimiter(rate.Limit(quota.MaxQPS), burstFor(quota.MaxQPS))
	}
	return l
}

func newTenant(quota Quota, cfg hnsw.Config) *tenant {
	t := &tenant{cfg: cfg}
	t.limits.Store(newLimits(quota))
	return t
}

func (t *tenant) quota() Quota { return t.limits.Load().quota }

// quota.json sits next to the tenant's WAL and snapshot so a restart brings
// the tenant back with the limits it was created with. A missing file (a
// tenant created before quotas were saved) means unlimited.
const quotaFile = "quota.json"

func loadQuota(dir string) (Quota, error) {
	var q Quota
	b, err := os.ReadFile(filepath.Join(dir, quotaFile))
	if errors.Is(err, os.ErrNotExist) {
		return q, nil
	}
	if err != nil {
		return q, err
	}
	err = json.Unmarshal(b, &q)
	return q, err
}

func saveQuota(dir string, q Quota) error {
	root, err := os.OpenRoot(dir)
	if err != nil {
		return err
	}
	defer root.Close()
	return saveQuotaRoot(root, q)
}

func saveQuotaRoot(root *os.Root, q Quota) error {
	b, err := json.Marshal(q)
	if err != nil {
		return err
	}
	return writeRootFileAtomic(root, quotaFile, b)
}

func burstFor(qps float64) int {
	maxInt := int(^uint(0) >> 1)
	if qps >= float64(maxInt) {
		return maxInt
	}
	b := int(qps)
	if b < 1 {
		b = 1
	}
	return b
}

// acquire returns the tenant's entry with its Engine open, opening it on
// first access. The caller must call t.use.RUnlock when done with it.
func (s *Store) acquire(tenantID string) (*tenant, error) {
	if s.closed.Load() {
		return nil, ErrStoreClosed
	}
	if tenantID == "" {
		tenantID = DefaultTenant
	}

	s.mu.RLock()
	t, ok := s.tenants[tenantID]
	if !ok {
		s.mu.RUnlock()
		return nil, ErrTenantNotFound
	}
	t.use.RLock()
	if s.closed.Load() {
		t.use.RUnlock()
		s.mu.RUnlock()
		return nil, ErrStoreClosed
	}
	if t.engine != nil {
		s.mu.RUnlock()
		t.lastUsed.Store(time.Now().UnixNano())
		return t, nil
	}
	t.use.RUnlock()
	s.mu.RUnlock()

	s.mu.Lock()
	defer s.mu.Unlock()
	if s.closed.Load() {
		return nil, ErrStoreClosed
	}
	// Re-check under the write lock: another goroutine may have opened it,
	// or deleted the tenant, while we waited.
	if t, ok = s.tenants[tenantID]; !ok {
		return nil, ErrTenantNotFound
	}
	if t.engine == nil {
		eng, err := s.openTenant(tenantID, t.cfg)
		if err != nil {
			err = fmt.Errorf("tenant %s: %w", tenantID, err)
			if t.openErr != err.Error() {
				log.Printf("nucladbd: can't open %v", err)
				t.openErr = err.Error()
			}
			return nil, err
		}
		t.openErr = ""
		if s.exactFilterLimit > 0 {
			eng.SetExactFilterLimit(s.exactFilterLimit)
		}
		if s.walRetention > 0 {
			eng.SetWALRetention(s.walRetention)
		}
		if t.fsync == "interval" && !s.forceSync {
			eng.SetSyncInterval(s.FsyncInterval())
		}
		t.engine = eng
	}
	t.use.RLock()
	t.lastUsed.Store(time.Now().UnixNano())
	return t, nil
}

// openTenant resolves the tenant directory inside the configured store
// root and fsyncs that directory after creating the WAL.
func (s *Store) openTenant(id string, cfg hnsw.Config) (*Engine, error) {
	if !filepath.IsLocal(id) || filepath.Base(id) != id {
		return nil, ErrInvalidTenantID
	}
	root, err := os.OpenRoot(s.rootDir)
	if err != nil {
		return nil, err
	}
	defer root.Close()
	dir, err := root.Open(id)
	if err != nil {
		return nil, err
	}
	defer dir.Close()
	return openEngine(filepath.Join(s.rootDir, id), cfg, dir.Sync)
}

// Engine returns tenantID's underlying Engine, opening it on first access
// if needed. It's an escape hatch for callers that need a lower-level API
// Store doesn't expose itself, such as wiring per-tenant WAL replication.
// A tenant handed out here is never closed by CloseIdle.
func (s *Store) Engine(tenantID string) (*Engine, error) {
	t, err := s.acquire(tenantID)
	if err != nil {
		return nil, err
	}
	defer t.use.RUnlock()
	t.pinned.Store(true)
	return t.engine, nil
}

// CloseIdle snapshots and closes the engines of tenants unused for longer
// than maxIdle, releasing their memory and file handles. The next request
// for one reopens it. Returns how many were closed.
// Known limit: closes under the store-wide lock, so every tenant waits on the
// snapshots; fine for an occasional sweep, a per-tenant open/close state if
// sweeps ever get slow.
func (s *Store) CloseIdle(maxIdle time.Duration) (int, error) {
	cutoff := time.Now().Add(-maxIdle).UnixNano()
	s.mu.Lock()
	defer s.mu.Unlock()
	var errs []error
	closed := 0
	for id, t := range s.tenants {
		if t.engine == nil || t.pinned.Load() || t.lastUsed.Load() > cutoff || !t.use.TryLock() {
			continue
		}
		n := t.engine.Len()
		if err := t.engine.Close(); err != nil {
			errs = append(errs, fmt.Errorf("close %s: %w", id, err))
		} else {
			t.engine, t.idleLen = nil, n
			closed++
		}
		t.use.Unlock()
	}
	return closed, errors.Join(errs...)
}

// DeleteTenant closes tenantID and removes all of its data from disk. The
// default tenant can't be deleted.
func (s *Store) DeleteTenant(tenantID string) error {
	if s.closed.Load() {
		return ErrStoreClosed
	}
	if tenantID == "" || tenantID == DefaultTenant {
		return ErrDefaultTenant
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.closed.Load() {
		return ErrStoreClosed
	}
	t, ok := s.tenants[tenantID]
	if !ok {
		return ErrTenantNotFound
	}
	t.use.Lock() // wait out requests already inside it
	defer t.use.Unlock()
	if t.engine != nil {
		if err := t.engine.discard(); err != nil {
			return err
		}
		t.engine = nil
	}
	dir := filepath.Join(s.rootDir, tenantID)
	tombstone := filepath.Join(s.rootDir, fmt.Sprintf(".deleted-%d-%s", time.Now().UnixNano(), tenantID))
	if err := os.Rename(dir, tombstone); err != nil {
		return err
	}
	if err := syncDir(s.rootDir); err != nil {
		_ = os.Rename(tombstone, dir)
		return err
	}
	delete(s.tenants, tenantID)
	return os.RemoveAll(tombstone)
}

// SetQuota replaces tenantID's quota, on disk and for requests from now on.
func (s *Store) SetQuota(tenantID string, quota Quota) error {
	if s.closed.Load() {
		return ErrStoreClosed
	}
	if err := validateQuota(quota); err != nil {
		return err
	}
	if tenantID == "" {
		tenantID = DefaultTenant
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.closed.Load() {
		return ErrStoreClosed
	}
	t, ok := s.tenants[tenantID]
	if !ok {
		return ErrTenantNotFound
	}
	if err := saveQuota(filepath.Join(s.rootDir, tenantID), quota); err != nil {
		return err
	}
	t.limits.Store(newLimits(quota))
	return nil
}

// Get returns id's vector and metadata within tenantID.
func (s *Store) Get(tenantID string, id uint64) ([]float32, map[string]string, error) {
	v, md, _, err := s.get(tenantID, id, false)
	return v, md, err
}

// GetWithSequence reads a record and its tenant's sequence atomically.
func (s *Store) GetWithSequence(tenantID string, id uint64) ([]float32, map[string]string, uint64, error) {
	return s.get(tenantID, id, true)
}

func (s *Store) get(tenantID string, id uint64, sequence bool) ([]float32, map[string]string, uint64, error) {
	t, err := s.acquire(tenantID)
	if err != nil {
		return nil, nil, 0, err
	}
	defer t.use.RUnlock()
	if !t.allow(1) {
		return nil, nil, 0, ErrRateLimited
	}
	var seq uint64
	if sequence {
		t.engine.mu.Lock()
		defer t.engine.mu.Unlock()
		seq = t.engine.seq
	}
	v, md, ok := t.engine.Get(id)
	if !ok {
		return nil, nil, 0, ErrNotFound
	}
	return v, md, seq, nil
}

// Stored is one vector read back by GetMany. Found is false for an id
// that isn't stored.
type Stored struct {
	Vector   []float32
	Metadata map[string]string
	Found    bool
}

// GetMany reads ids from one tenant. It counts len(ids) requests against
// the tenant's rate limit, as InsertBatches does for a batch, unless
// charge is false: a search returning its matches' vectors has paid for
// them already.
func (s *Store) GetMany(tenantID string, ids []uint64, charge bool) ([]Stored, error) {
	t, err := s.acquire(tenantID)
	if err != nil {
		return nil, err
	}
	defer t.use.RUnlock()
	if charge {
		if err := t.fitsBurst(len(ids)); err != nil {
			return nil, err
		}
		if !t.allow(len(ids)) {
			return nil, ErrRateLimited
		}
	}
	out := make([]Stored, len(ids))
	for i, id := range ids {
		v, md, ok := t.engine.Get(id)
		out[i] = Stored{Vector: v, Metadata: md, Found: ok}
	}
	return out, nil
}

// List pages through tenantID's ids in ascending order (see Engine.List).
func (s *Store) List(tenantID string, start uint64, limit int) ([]uint64, bool, error) {
	t, err := s.acquire(tenantID)
	if err != nil {
		return nil, false, err
	}
	defer t.use.RUnlock()
	if !t.allow(1) {
		return nil, false, ErrRateLimited
	}
	ids, more := t.engine.List(start, limit)
	return ids, more, nil
}

// ListMatching is List restricted to ids matching filters.
func (s *Store) ListMatching(tenantID string, start uint64, limit int, filters []Filter) ([]uint64, bool, error) {
	t, err := s.acquire(tenantID)
	if err != nil {
		return nil, false, err
	}
	defer t.use.RUnlock()
	if !t.allow(1) {
		return nil, false, ErrRateLimited
	}
	return t.engine.ListMatching(start, limit, filters)
}

// DeleteMatching deletes every vector in tenantID matching filters (see
// Engine.DeleteMatching). It counts as one request.
func (s *Store) DeleteMatching(tenantID string, filters []Filter) (int, error) {
	t, err := s.acquire(tenantID)
	if err != nil {
		return 0, err
	}
	defer t.use.RUnlock()
	if !t.allow(1) {
		return 0, ErrRateLimited
	}
	return t.engine.DeleteMatching(filters)
}

// UpdateMetadata replaces id's metadata within tenantID.
func (s *Store) UpdateMetadata(tenantID string, id uint64, metadata map[string]string) error {
	t, err := s.acquire(tenantID)
	if err != nil {
		return err
	}
	defer t.use.RUnlock()
	if !t.allow(1) {
		return ErrRateLimited
	}
	return t.engine.UpdateMetadata(id, metadata)
}

// reserve checks the quota for ids and holds room for the ones that are new.
// Upserting an id that already exists doesn't use any. The caller must call
// the returned release once the insert is done.
func (s *Store) reserve(t *tenant, ids []uint64) (release func(), err error) {
	limit := t.quota().MaxVectors
	if limit <= 0 {
		return func() {}, nil
	}
	n := int64(t.engine.CountNew(ids))
	if int64(t.engine.Len())+t.reserved.Add(n) > limit {
		t.reserved.Add(-n)
		return nil, ErrQuotaExceeded
	}
	return func() { t.reserved.Add(-n) }, nil
}

// Insert durably upserts id -> (vector, metadata) within tenantID.
func (s *Store) Insert(tenantID string, id uint64, vector []float32, metadata map[string]string) error {
	return s.InsertIfSequence(tenantID, id, vector, metadata, nil)
}

// InsertIfSequence optionally compares the tenant sequence before upserting.
func (s *Store) InsertIfSequence(tenantID string, id uint64, vector []float32, metadata map[string]string, expected *uint64) error {
	t, err := s.acquire(tenantID)
	if err != nil {
		return err
	}
	defer t.use.RUnlock()
	if !t.allow(1) {
		return ErrRateLimited
	}
	release, err := s.reserve(t, []uint64{id})
	if err != nil {
		return err
	}
	defer release()
	return t.engine.insert(id, vector, metadata, expected)
}

// InsertBatch durably upserts items within tenantID with one shared fsync.
// Used by the BatchUpsert RPC for bulk loads.
func (s *Store) InsertBatch(tenantID string, items []InsertItem) error {
	return s.InsertBatches([]TenantBatch{{TenantID: tenantID, Items: items}})
}

// TenantBatch is one tenant's share of a multi-tenant upsert.
type TenantBatch struct {
	TenantID string
	Items    []InsertItem
}

// InsertBatches upserts several tenants' batches. Every tenant, vector
// dimension, rate limit and quota is checked before anything is written,
// so a request that would be refused is refused whole. Each tenant is then
// its own durable batch: a disk error partway through can still leave the
// earlier tenants written.
func (s *Store) InsertBatches(batches []TenantBatch) error {
	tenants := make([]*tenant, len(batches))
	for i, b := range batches {
		t, err := s.acquire(b.TenantID)
		if err != nil {
			return err
		}
		defer t.use.RUnlock()
		for _, it := range b.Items {
			if err := validateStoredVector(it.Vector, t.cfg); err != nil {
				return err
			}
		}
		if err := t.fitsBurst(len(b.Items)); err != nil {
			return err
		}
		tenants[i] = t
	}
	for i, b := range batches {
		if !tenants[i].allow(len(b.Items)) {
			return ErrRateLimited
		}
	}
	for i, b := range batches {
		ids := make([]uint64, len(b.Items))
		for j, it := range b.Items {
			ids[j] = it.ID
		}
		release, err := s.reserve(tenants[i], ids)
		if err != nil {
			return err
		}
		defer release()
	}
	for i, b := range batches {
		if err := tenants[i].engine.InsertBatch(b.Items); err != nil {
			return err
		}
	}
	return nil
}

// Delete durably removes id within tenantID.
func (s *Store) Delete(tenantID string, id uint64) error {
	_, err := s.DeleteIfPresent(tenantID, id)
	return err
}

// DeleteIfPresent is Delete that also reports whether id was stored.
func (s *Store) DeleteIfPresent(tenantID string, id uint64) (bool, error) {
	t, err := s.acquire(tenantID)
	if err != nil {
		return false, err
	}
	defer t.use.RUnlock()
	if !t.allow(1) {
		return false, ErrRateLimited
	}
	return t.engine.DeleteIfPresent(id)
}

// Search finds the nearest neighbors of query within tenantID.
func (s *Store) Search(tenantID string, query []float32, topK, ef int, filters []Filter) ([]Result, error) {
	return s.SearchContext(context.Background(), tenantID, query, topK, ef, filters)
}

// SearchContext is Search with cooperative cancellation.
func (s *Store) SearchContext(ctx context.Context, tenantID string, query []float32, topK, ef int, filters []Filter) ([]Result, error) {
	t, err := s.acquire(tenantID)
	if err != nil {
		return nil, err
	}
	defer t.use.RUnlock()
	if !t.allow(1) {
		return nil, ErrRateLimited
	}
	return t.engine.SearchContext(ctx, query, topK, ef, filters)
}

// SearchText ranks tenantID's texts by BM25 (see Engine.SearchText).
// charge false skips the rate limit, for a hybrid search's second part.
func (s *Store) SearchText(tenantID, query string, topK int, filters []Filter, charge bool, stats *TextStats) ([]Result, error) {
	t, err := s.acquire(tenantID)
	if err != nil {
		return nil, err
	}
	defer t.use.RUnlock()
	if charge && !t.allow(1) {
		return nil, ErrRateLimited
	}
	return t.engine.SearchText(query, topK, filters, stats)
}

// TextStats reports tenantID's BM25 counts for query (see
// Engine.TextStats). Not rate limited: it's a few map lookups, and the
// search it's gathered for is charged.
func (s *Store) TextStats(tenantID, query string) (TextStats, error) {
	t, err := s.acquire(tenantID)
	if err != nil {
		return TextStats{}, err
	}
	defer t.use.RUnlock()
	return t.engine.TextStats(query), nil
}

// SearchNamedContext is SearchContext over a tenant's vectors named name.
func (s *Store) SearchNamedContext(ctx context.Context, tenantID, name string, query []float32, topK, ef int, filters []Filter) ([]Result, error) {
	t, err := s.acquire(tenantID)
	if err != nil {
		return nil, err
	}
	defer t.use.RUnlock()
	if !t.allow(1) {
		return nil, ErrRateLimited
	}
	return t.engine.SearchNamedContext(ctx, name, query, topK, ef, filters)
}

// SearchSparse ranks tenantID's sparse vectors by dot product with the
// query (see Engine.SearchSparse). charge is as for SearchText.
func (s *Store) SearchSparse(tenantID string, indices []uint32, values []float32, topK int, filters []Filter, charge bool) ([]Result, error) {
	t, err := s.acquire(tenantID)
	if err != nil {
		return nil, err
	}
	defer t.use.RUnlock()
	if charge && !t.allow(1) {
		return nil, ErrRateLimited
	}
	return t.engine.SearchSparse(indices, values, topK, filters)
}

// TenantStats reports one tenant's current usage against its quota.
type TenantStats struct {
	VectorCount int
	Quota       Quota
	Index       IndexSpec
	// OpenError is why the tenant's files couldn't be opened the last
	// time it was used, or "" if they could (or it hasn't been used yet).
	OpenError string
}

// CheckTenant opens a tenant and verifies that its state is readable
// without consuming its request quota.
func (s *Store) CheckTenant(tenantID string) error {
	t, err := s.acquire(tenantID)
	if err != nil {
		return err
	}
	t.use.RUnlock()
	return nil
}

// Stats returns tenantID's current usage.
func (s *Store) Stats(tenantID string) (TenantStats, error) {
	t, err := s.acquire(tenantID)
	if err != nil {
		return TenantStats{}, err
	}
	defer t.use.RUnlock()
	if !t.allow(1) { // a count is a request like any other
		return TenantStats{}, ErrRateLimited
	}
	return TenantStats{VectorCount: t.engine.Len(), Quota: t.quota(), Index: t.spec()}, nil
}

// AllStats reports every known tenant's current usage, without forcing an
// unopened tenant's Engine open just to answer the question — a tenant
// that's never been written to or read from reports VectorCount 0
// directly, rather than paying the cost of opening its (necessarily
// empty) WAL and snapshot files. Intended for a periodic metrics sweep,
// where touching every tenant on every tick would defeat the point of
// lazy-opening them in the first place.
func (s *Store) AllStats() map[string]TenantStats {
	s.mu.RLock()
	defer s.mu.RUnlock()
	out := make(map[string]TenantStats, len(s.tenants))
	for id, t := range s.tenants {
		t.use.RLock()
		count := t.idleLen
		if t.engine != nil {
			count = t.engine.Len()
		}
		out[id] = TenantStats{VectorCount: count, Quota: t.quota(), Index: t.spec(), OpenError: t.openErr}
		t.use.RUnlock()
	}
	return out
}

// Snapshot snapshots every currently-open tenant engine. One tenant failing
// doesn't stop the others; every failure is returned, joined.
func (s *Store) Snapshot() error {
	if s.closed.Load() {
		return ErrStoreClosed
	}
	var errs []error
	for _, t := range s.openTenants() {
		if err := t.engine.Snapshot(); err != nil {
			errs = append(errs, fmt.Errorf("snapshot %s: %w", t.engine.dir, err))
		}
		t.use.RUnlock()
	}
	return errors.Join(errs...)
}

// openTenants returns every tenant with an open engine, each read-locked so
// CloseIdle leaves it alone. The caller unlocks each one.
func (s *Store) openTenants() []*tenant {
	s.mu.RLock()
	defer s.mu.RUnlock()
	var out []*tenant
	for _, t := range s.tenants {
		t.use.RLock()
		if t.engine == nil {
			t.use.RUnlock()
			continue
		}
		out = append(out, t)
	}
	return out
}

// Close snapshots and closes every currently-open tenant engine.
func (s *Store) Close() error {
	if !s.closed.CompareAndSwap(false, true) {
		return nil
	}
	var errs []error
	// t.engine is written under s.mu everywhere else (acquire, CloseIdle),
	// so hold it here too. Callers still using an engine hold only t.use.
	s.mu.Lock()
	defer s.mu.Unlock()
	for _, t := range s.tenants {
		t.use.Lock()
		if t.engine == nil {
			t.use.Unlock()
			continue
		}
		if err := t.engine.Close(); err != nil {
			errs = append(errs, fmt.Errorf("close %s: %w", t.engine.dir, err))
		}
		t.engine = nil
		t.use.Unlock()
	}
	if s.lock != nil {
		_ = s.lock.Close()
	}
	return errors.Join(errs...)
}
