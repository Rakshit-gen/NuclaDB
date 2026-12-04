// Command nucladbd runs the NuclaDB server: it opens (or creates) a
// database directory, serves the gRPC API and a REST/JSON facade over it,
// publishes OpenTelemetry traces and Prometheus metrics, and periodically
// snapshots to disk so restart never has to replay the WAL from empty.
package main

import (
	"context"
	"crypto/tls"
	"encoding/json"
	"flag"
	"fmt"
	"log"
	"net"
	"net/http"
	"os"
	"os/signal"
	"path/filepath"
	"runtime/debug"
	"runtime/metrics"
	"strings"
	"sync"
	"syscall"
	"time"

	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/collectors"
	"go.opentelemetry.io/contrib/instrumentation/google.golang.org/grpc/otelgrpc"
	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/health"
	healthpb "google.golang.org/grpc/health/grpc_health_v1"
	"google.golang.org/grpc/reflection"

	"github.com/Rakshit-gen/nucladb/internal/api/gateway"
	grpcapi "github.com/Rakshit-gen/nucladb/internal/api/grpc"
	"github.com/Rakshit-gen/nucladb/internal/auth"
	"github.com/Rakshit-gen/nucladb/internal/cluster/clustertls"
	"github.com/Rakshit-gen/nucladb/internal/cluster/member"
	"github.com/Rakshit-gen/nucladb/internal/engine"
	"github.com/Rakshit-gen/nucladb/internal/index/hnsw"
	"github.com/Rakshit-gen/nucladb/internal/telemetry"
	pb "github.com/Rakshit-gen/nucladb/proto/nucladbv1"
)

// version is set at release time with -ldflags "-X main.version=...".
var version = "dev"

func main() {
	var (
		dataDir        = flag.String("data-dir", "./data", "directory holding the WAL and snapshot files")
		grpcAddr       = flag.String("grpc-addr", "127.0.0.1:9090", "gRPC listen address")
		httpAddr       = flag.String("http-addr", "127.0.0.1:8080", "REST/JSON + /metrics listen address")
		dim            = flag.Int("dim", 128, "vector dimension for tenants created without their own")
		metric         = flag.String("metric", "cosine", "distance metric for tenants created without their own: cosine, l2, or dot")
		index          = flag.String("index", "hnsw", "index kind for tenants created without their own: hnsw; sq8 (graph searched on 8-bit codes, full vectors in a file; cosine or l2 only); or pq (compressed codes, no graph; cosine or l2 only)")
		m              = flag.Int("m", 16, "HNSW M: bidirectional links per node above layer 0")
		efConstruction = flag.Int("ef-construction", 200, "HNSW build-time candidate list size")
		snapshotEvery  = flag.Duration("snapshot-interval", 5*time.Minute, "how often to snapshot to disk")
		maxMessage     = flag.Int("max-message-bytes", 64<<20, "largest gRPC message or REST body accepted, in bytes")
		maxDim         = flag.Int("max-dim", engine.DefaultMaxDim, "largest vector dimension a tenant may be created with")
		fsyncInterval  = flag.Duration("fsync-interval", engine.DefaultFsyncInterval, "how often tenants created with fsync=interval flush their log to disk")
		searchLimit    = flag.Int("expensive-search-limit", 0, "maximum concurrent expensive local searches (0 uses half of Go CPU parallelism, minimum 1)")
		exactFilter    = flag.Int("exact-filter-limit", engine.DefaultExactFilterLimit, "filters matching at most this many vectors are answered by scoring every match")
		idleTimeout    = flag.Duration("tenant-idle-timeout", 30*time.Minute, "close tenants unused for this long (0 keeps them open)")
		apiKeys        = flag.String("api-keys", "", "JSON file of API keys (see internal/auth); without it or NUCLADB_API_KEY every request is allowed and keys can't be issued")
		requireTenant  = flag.Bool("require-tenant", false, "refuse data calls that leave tenant_id empty, instead of using the default tenant")
		allowUnauth    = flag.Bool("allow-unauthenticated", false, "explicitly allow an unauthenticated non-loopback listener")
		tlsCert        = flag.String("tls-cert", "", "TLS certificate file; with -tls-key, serves gRPC and REST over TLS")
		tlsKey         = flag.String("tls-key", "", "TLS private key file")
		metricsEvery   = flag.Duration("metrics-interval", 15*time.Second, "how often to refresh per-tenant usage gauges")
		clusterNode    = flag.String("cluster-node-id", "", "this node's cluster id; set to run as a cluster member")
		clusterPeers   = flag.String("cluster-peers", "", "starts a new cluster: every first node, the same on each: id=raftAddr,grpcAddr,replAddr;...")
		clusterJoin    = flag.String("cluster-join", "", "joins a running cluster instead: comma-separated replication addresses of its members")
		clusterRaft    = flag.String("cluster-raft-addr", "", "with -cluster-join: this node's Raft address")
		clusterRepl    = flag.String("cluster-repl-addr", "", "with -cluster-join: this node's replication address")
		clusterCert    = flag.String("cluster-cert", "", "node certificate signed by the cluster CA (see nucladbd cluster-certs); without it every cluster address must be loopback")
		clusterKey     = flag.String("cluster-key", "", "the node certificate's private key")
		clusterCA      = flag.String("cluster-ca", "", "the cluster CA certificate")
		writeAck       = flag.String("write-ack", member.AckReplica, "cluster mode: confirm writes once a replica has them (replica) or once the shard leader has them (leader)")
		shards         = flag.Int("shards", 8, "cluster mode: number of shards each tenant is split into; fixed when the cluster starts")
		replication    = flag.Int("replication-factor", 2, "cluster mode: copies of each shard (leader plus replicas)")
		walRetention   = flag.Int64("wal-retention-bytes", 64<<20, "cluster mode: bytes of WAL each shard copy keeps after a snapshot, so a lagging replica can catch up without a full snapshot")
	)
	if len(os.Args) == 2 && (os.Args[1] == "version" || os.Args[1] == "-version") {
		fmt.Println("nucladbd", version)
		return
	}
	if ok, err := clusterCommand(os.Args[1:]); ok {
		if err != nil {
			log.Fatalf("nucladbd: %v", err)
		}
		return
	}
	flag.Parse()
	if err := noArgs(flag.CommandLine); err != nil {
		log.Fatalf("nucladbd: %v", err)
	}
	if *searchLimit < 0 || *searchLimit > grpcapi.MaxExpensiveSearchLimit {
		log.Fatalf("nucladbd: -expensive-search-limit must be between 0 and %d", grpcapi.MaxExpensiveSearchLimit)
	}

	clustered := *clusterNode != "" || *clusterPeers != "" || *clusterJoin != ""
	var (
		peers   []member.Peer
		self    member.Peer
		join    []string
		cluster *tls.Config
	)
	if clustered {
		if *clusterNode == "" || (*clusterPeers == "") == (*clusterJoin == "") {
			log.Fatalf("nucladbd: cluster mode needs -cluster-node-id and one of -cluster-peers or -cluster-join")
		}
		grpcSet := false
		flag.Visit(func(f *flag.Flag) { grpcSet = grpcSet || f.Name == "grpc-addr" })
		if *clusterPeers != "" {
			var err error
			if peers, err = member.ParsePeers(*clusterPeers); err != nil {
				log.Fatalf("nucladbd: %v", err)
			}
			for _, p := range peers {
				if p.ID == *clusterNode {
					self = p
				}
			}
			if self.ID == "" {
				log.Fatalf("nucladbd: %s is not in -cluster-peers", *clusterNode)
			}
			if grpcSet && *grpcAddr != self.API {
				log.Fatalf("nucladbd: -grpc-addr %s differs from this node's address %s in -cluster-peers", *grpcAddr, self.API)
			}
			*grpcAddr = self.API
		} else {
			if *clusterRaft == "" || *clusterRepl == "" || !grpcSet {
				log.Fatalf("nucladbd: -cluster-join needs -grpc-addr, -cluster-raft-addr and -cluster-repl-addr")
			}
			self = member.Peer{ID: *clusterNode, Raft: *clusterRaft, API: *grpcAddr, Repl: *clusterRepl}
			join = strings.Split(*clusterJoin, ",")
		}
		if *clusterCert != "" {
			if *tlsCert != "" {
				log.Fatalf("nucladbd: in cluster mode the API is served with -cluster-cert; drop -tls-cert")
			}
			var err error
			if cluster, err = clustertls.Load(*clusterCert, *clusterKey, *clusterCA); err != nil {
				log.Fatalf("nucladbd: loading cluster certificates: %v", err)
			}
			// Clients reach the API over TLS with the node's certificate;
			// they need no certificate of their own, only an API key.
			*tlsCert, *tlsKey = *clusterCert, *clusterKey
		} else if *tlsCert != "" {
			log.Fatalf("nucladbd: cluster mode serves TLS with -cluster-cert, not -tls-cert")
		}
	}
	if *dim <= 0 || *m <= 1 || *efConstruction <= 0 {
		log.Fatalf("nucladbd: -dim and -ef-construction must be positive and -m must be at least 2")
	}
	if *snapshotEvery <= 0 || *metricsEvery <= 0 || *idleTimeout < 0 || (*idleTimeout > 0 && *idleTimeout < 2*time.Nanosecond) {
		log.Fatalf("nucladbd: snapshot/metrics intervals must be positive and tenant idle timeout must be 0 or at least 2ns")
	}
	if *maxDim <= 0 {
		log.Fatalf("nucladbd: -max-dim must be positive")
	}
	if *fsyncInterval <= 0 {
		log.Fatalf("nucladbd: -fsync-interval must be positive")
	}
	if *walRetention < 0 {
		log.Fatalf("nucladbd: -wal-retention-bytes must not be negative")
	}
	if *maxMessage <= 0 || *exactFilter < 0 {
		log.Fatalf("nucladbd: max-message-bytes must be positive and exact-filter-limit non-negative")
	}
	envAPIKey := os.Getenv("NUCLADB_API_KEY")
	if *apiKeys == "" && envAPIKey == "" && !*allowUnauth && (!loopbackAddress(*grpcAddr) || !loopbackAddress(*httpAddr)) {
		log.Fatalf("nucladbd: refusing unauthenticated non-loopback listeners; configure -api-keys or explicitly pass -allow-unauthenticated")
	}

	hnswMetric, ok := hnsw.MetricByName(*metric)
	if !ok {
		log.Fatalf("nucladbd: unknown metric %q (want cosine, l2, or dot)", *metric)
	}
	if *index != "hnsw" && *index != "pq" && *index != "sq8" {
		log.Fatalf("nucladbd: unknown index %q (want hnsw, pq or sq8)", *index)
	}

	ctx := context.Background()
	shutdownTracing, err := telemetry.SetupTracing(ctx, "nucladbd")
	if err != nil {
		log.Fatalf("nucladbd: setting up tracing: %v", err)
	}
	defer func() {
		if err := shutdownTracing(context.Background()); err != nil {
			log.Printf("nucladbd: tracing shutdown: %v", err)
		}
	}()

	go returnIdleMemory()

	registry := prometheus.NewRegistry()
	registry.MustRegister(collectors.NewGoCollector(), collectors.NewProcessCollector(collectors.ProcessCollectorOpts{}))
	metrics := telemetry.NewMetrics(registry)
	telemetry.RegisterWriteStages(registry)

	store, err := engine.OpenStore(*dataDir, hnsw.Config{
		Dim:            *dim,
		M:              *m,
		EfConstruction: *efConstruction,
		Metric:         hnswMetric,
		PQ:             *index == "pq",
		SQ:             *index == "sq8",
	})
	if err != nil {
		log.Fatalf("nucladbd: opening store at %s: %v", *dataDir, err)
	}
	store.SetExactFilterLimit(*exactFilter)
	store.SetMaxDim(*maxDim)
	store.SetFsyncInterval(*fsyncInterval)
	if *clusterNode != "" {
		store.SetWALRetention(*walRetention)
	}
	log.Printf("nucladbd: opened %s (dim=%d, metric=%s, index=%s)", *dataDir, *dim, *metric, *index)

	svc := grpcapi.NewWithExpensiveSearchLimit(store, *searchLimit)

	var configuredKeys *auth.Keys
	if *apiKeys != "" || envAPIKey != "" {
		if *apiKeys != "" {
			configuredKeys, err = auth.Load(*apiKeys)
		} else {
			configuredKeys, err = auth.New([]auth.Key{{Key: envAPIKey, Tenants: []string{"*"}, Admin: true}})
		}
		if err != nil {
			log.Fatal("nucladbd: invalid API-key configuration; verify the configured keys and file permissions")
		}
		// Keys issued through the API are kept as hashes next to the tenants,
		// or in a bucket for hosts whose disk doesn't outlast a deploy.
		var issued auth.Store = auth.FileStore(filepath.Join(*dataDir, "api_keys.json"))
		if u := os.Getenv("NUCLADB_KEYS_S3_URL"); u != "" {
			region := os.Getenv("NUCLADB_KEYS_S3_REGION")
			if region == "" {
				region = "auto"
			}
			issued = &auth.S3Store{
				URL:       u,
				Region:    region,
				AccessKey: os.Getenv("NUCLADB_KEYS_S3_ACCESS_KEY_ID"),
				SecretKey: os.Getenv("NUCLADB_KEYS_S3_SECRET_ACCESS_KEY"),
			}
			log.Printf("nucladbd: issued API keys are kept at %s", u)
		}
		// A cluster keeps issued keys in Raft, so every node takes them.
		if !clustered {
			if err := configuredKeys.IssuedIn(issued); err != nil {
				log.Fatalf("nucladbd: loading issued API keys: %v", err)
			}
		}
		svc.RequireKeys(configuredKeys)
	} else {
		log.Printf("nucladbd: no -api-keys file, so every request is allowed")
	}
	if *requireTenant {
		svc.RequireTenant()
	}
	var node *member.Member
	if clustered {
		dial := []grpc.DialOption{grpc.WithTransportCredentials(insecure.NewCredentials())}
		if cluster != nil {
			dial = []grpc.DialOption{clustertls.DialOption(cluster)}
		}
		node, err = member.Start(member.Config{
			Self:              self,
			Peers:             peers,
			Join:              join,
			Shards:            *shards,
			ReplicationFactor: *replication,
			DataDir:           *dataDir,
			Store:             store,
			Default:           engine.IndexSpec{Dim: *dim, Metric: *metric, Index: *index},
			Keys:              configuredKeys,
			TLS:               cluster,
			DialOptions:       dial,
			WriteAck:          *writeAck,
		})
		if err != nil {
			log.Fatalf("nucladbd: starting cluster member: %v", err)
		}
		svc.ServeCluster(node)
		registry.MustRegister(node.Collector())
		log.Printf("nucladbd: cluster node %s, %d shards, replication factor %d, writes confirmed by the %s, tls %v", *clusterNode, *shards, *replication, *writeAck, cluster != nil)
	}

	if (*tlsCert == "") != (*tlsKey == "") {
		log.Fatalf("nucladbd: -tls-cert and -tls-key go together")
	}

	opts := []grpc.ServerOption{
		grpc.MaxRecvMsgSize(*maxMessage),
		grpc.StatsHandler(otelgrpc.NewServerHandler()),
		grpc.ChainUnaryInterceptor(metrics.UnaryServerInterceptor(), auth.UnaryServerInterceptor()),
	}
	if configuredKeys != nil {
		opts = append(opts, grpc.InTapHandle(auth.TapHandle(configuredKeys)))
	}
	if *tlsCert != "" {
		creds, err := credentials.NewServerTLSFromFile(*tlsCert, *tlsKey)
		if err != nil {
			log.Fatalf("nucladbd: loading TLS certificate: %v", err)
		}
		opts = append(opts, grpc.Creds(creds))
	}
	grpcServer := grpc.NewServer(opts...)
	pb.RegisterNuclaDBServer(grpcServer, svc)
	reflection.Register(grpcServer)

	healthServer := health.NewServer()
	healthServer.SetServingStatus("", healthpb.HealthCheckResponse_SERVING)
	healthpb.RegisterHealthServer(grpcServer, healthServer)

	lis, err := net.Listen("tcp", *grpcAddr)
	if err != nil {
		log.Fatalf("nucladbd: listening on %s: %v", *grpcAddr, err)
	}
	go func() {
		log.Printf("nucladbd: gRPC listening on %s", *grpcAddr)
		if err := grpcServer.Serve(lis); err != nil {
			log.Printf("nucladbd: gRPC server stopped: %v", err)
		}
	}()

	httpMux := http.NewServeMux()
	httpMux.Handle("/", gateway.New(svc, int64(*maxMessage)))
	metricsHandler := telemetry.Handler(registry)
	if configuredKeys != nil {
		metricsHandler = requireAdminKey(configuredKeys, metricsHandler)
	}
	httpMux.Handle("/metrics", metricsHandler)
	var backupHandler http.Handler = http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		// A large store takes longer than the server's write timeout to stream.
		_ = http.NewResponseController(w).SetWriteDeadline(time.Time{})
		w.Header().Set("Content-Type", "application/x-tar")
		w.Header().Set("Content-Disposition", `attachment; filename="nucladb-backup.tar"`)
		if err := store.Backup(w); err != nil {
			// Headers are gone by now; a cut-off archive fails to extract.
			log.Printf("nucladbd: backup failed: %v", err)
			panic(http.ErrAbortHandler)
		}
	})
	if configuredKeys != nil {
		backupHandler = requireAdminKey(configuredKeys, backupHandler)
	}
	httpMux.Handle("GET /backup", backupHandler)
	httpMux.HandleFunc("GET /livez", func(w http.ResponseWriter, _ *http.Request) {
		w.WriteHeader(http.StatusNoContent)
	})
	httpMux.HandleFunc("GET /healthz", func(w http.ResponseWriter, _ *http.Request) { healthz(w, store) })
	httpMux.HandleFunc("GET /readyz", func(w http.ResponseWriter, _ *http.Request) {
		if node != nil && !node.Ready() {
			http.Error(w, "cluster topology is not ready", http.StatusServiceUnavailable)
			return
		}
		if node == nil {
			if err := store.CheckTenant(engine.DefaultTenant); err != nil {
				http.Error(w, "default tenant is unavailable", http.StatusServiceUnavailable)
				return
			}
		}
		healthz(w, store)
	})
	httpServer := &http.Server{
		Addr: *httpAddr, Handler: httpMux,
		ReadHeaderTimeout: 5 * time.Second,
		ReadTimeout:       30 * time.Second,
		WriteTimeout:      30 * time.Second,
		IdleTimeout:       2 * time.Minute,
	}
	httpLis, err := net.Listen("tcp", *httpAddr)
	if err != nil {
		_ = lis.Close()
		log.Fatalf("nucladbd: listening on %s: %v", *httpAddr, err)
	}
	go func() {
		log.Printf("nucladbd: REST listening on %s (/metrics for Prometheus)", *httpAddr)
		serve := func() error { return httpServer.Serve(httpLis) }
		if *tlsCert != "" {
			serve = func() error { return httpServer.ServeTLS(httpLis, *tlsCert, *tlsKey) }
		}
		if err := serve(); err != nil && err != http.ErrServerClosed {
			log.Printf("nucladbd: REST server stopped: %v", err)
		}
	}()

	stopBackground := make(chan struct{})
	var background sync.WaitGroup
	startBackground := func(fn func()) { background.Add(1); go func() { defer background.Done(); fn() }() }
	startBackground(func() { periodicSnapshot(store, *snapshotEvery, stopBackground) })
	startBackground(func() { periodicMetricsRefresh(store, metrics, *metricsEvery, stopBackground) })
	if *idleTimeout > 0 {
		startBackground(func() { periodicIdleClose(store, *idleTimeout, stopBackground) })
	}

	sigCh := make(chan os.Signal, 1)
	signal.Notify(sigCh, syscall.SIGINT, syscall.SIGTERM)
	<-sigCh
	log.Println("nucladbd: shutting down")

	close(stopBackground)
	background.Wait()
	grpcStopped := make(chan struct{})
	go func() { grpcServer.GracefulStop(); close(grpcStopped) }()
	select {
	case <-grpcStopped:
	case <-time.After(10 * time.Second):
		grpcServer.Stop()
	}

	shutdownCtx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	if err := httpServer.Shutdown(shutdownCtx); err != nil {
		log.Printf("nucladbd: REST shutdown: %v", err)
	}

	if node != nil {
		if err := node.Close(); err != nil {
			log.Printf("nucladbd: leaving cluster: %v", err)
		}
	}
	if err := store.Close(); err != nil {
		log.Printf("nucladbd: final snapshot on shutdown failed: %v", err)
		return
	}
	log.Println("nucladbd: clean shutdown, final snapshot written")
}

// noArgs fails if fs was left with an argument that isn't a flag. Parsing
// stops there, so "-require-tenant true -api-keys keys.json" would run
// without the keys.
func noArgs(fs *flag.FlagSet) error {
	if fs.NArg() == 0 {
		return nil
	}
	return fmt.Errorf("unexpected argument %q (every setting is a flag, and on/off flags take a value only as -flag=false)", fs.Arg(0))
}

func loopbackAddress(addr string) bool {
	host, _, err := net.SplitHostPort(addr)
	if err != nil {
		return false
	}
	host = strings.Trim(host, "[]")
	if strings.EqualFold(host, "localhost") {
		return true
	}
	ip := net.ParseIP(host)
	return ip != nil && ip.IsLoopback()
}

func requireAdminKey(keys *auth.Keys, next http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		key := auth.FromHeader(r.Header.Get("Authorization"), r.Header.Get("X-API-Key"))
		if err := keys.Allow(auth.WithKey(r.Context(), key), "", true); err != nil {
			http.Error(w, "unauthorized", http.StatusUnauthorized)
			return
		}
		next.ServeHTTP(w, r)
	})
}

func periodicSnapshot(store *engine.Store, interval time.Duration, stop <-chan struct{}) {
	ticker := time.NewTicker(interval)
	defer ticker.Stop()
	for {
		select {
		case <-ticker.C:
			if err := store.Snapshot(); err != nil {
				log.Printf("nucladbd: periodic snapshot failed: %v", err)
			} else {
				log.Printf("nucladbd: snapshot written")
			}
		case <-stop:
			return
		}
	}
}

func periodicIdleClose(store *engine.Store, idle time.Duration, stop <-chan struct{}) {
	ticker := time.NewTicker(idle / 2)
	defer ticker.Stop()
	for {
		select {
		case <-ticker.C:
			n, err := store.CloseIdle(idle)
			if err != nil {
				log.Printf("nucladbd: closing idle tenants: %v", err)
			}
			if n > 0 {
				log.Printf("nucladbd: closed %d idle tenants", n)
			}
		case <-stop:
			return
		}
	}
}

func periodicMetricsRefresh(store *engine.Store, metrics *telemetry.Metrics, interval time.Duration, stop <-chan struct{}) {
	ticker := time.NewTicker(interval)
	defer ticker.Stop()
	seen := make(map[string]struct{})
	for {
		select {
		case <-ticker.C:
			current := make(map[string]struct{})
			for tenantID, stats := range store.AllStats() {
				metrics.SetTenantStats(tenantID, stats.VectorCount, stats.Quota.MaxVectors)
				current[tenantID] = struct{}{}
			}
			for tenantID := range seen {
				if _, ok := current[tenantID]; !ok {
					metrics.DeleteTenantStats(tenantID)
				}
			}
			seen = current
		case <-stop:
			return
		}
	}
}

// returnIdleMemory hands freed heap back to the OS once it piles up. A
// bulk load leaves well over 100 MB of freed heap at 1M vectors, which Go
// otherwise keeps for minutes and which counts toward resident memory.
func returnIdleMemory() {
	sample := []metrics.Sample{{Name: "/memory/classes/heap/free:bytes"}}
	for range time.Tick(10 * time.Second) {
		metrics.Read(sample)
		if sample[0].Value.Kind() == metrics.KindUint64 && sample[0].Value.Uint64() > 64<<20 {
			debug.FreeOSMemory()
		}
	}
}

// healthz reports failed tenant opens. Tenants open on first use, so
// damage shows up after the tenant is accessed.
func healthz(w http.ResponseWriter, store *engine.Store) {
	broken := map[string]string{}
	for id, st := range store.AllStats() {
		if st.OpenError != "" {
			broken[id] = st.OpenError
		}
	}
	if len(broken) == 0 {
		w.WriteHeader(http.StatusNoContent)
		return
	}
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(http.StatusServiceUnavailable)
	_ = json.NewEncoder(w).Encode(map[string]any{"status": "degraded", "damaged_tenants": broken})
}
