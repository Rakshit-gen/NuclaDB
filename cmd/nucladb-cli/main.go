// Command nucladb-cli is a thin gRPC client for driving a running nucladbd
// instance from the terminal: vector reads and writes, search, and tenant
// admin. Every subcommand and flag is documented
// in docs/cli.md — this binary's --help output and that file are kept in
// sync by hand, so update both when a command changes.
package main

import (
	"context"
	"crypto/tls"
	"crypto/x509"
	"encoding/json"
	"flag"
	"fmt"
	"os"
	"strconv"
	"strings"
	"time"

	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials"
	"google.golang.org/grpc/credentials/insecure"
	healthpb "google.golang.org/grpc/health/grpc_health_v1"
	"google.golang.org/grpc/metadata"
	"google.golang.org/grpc/status"

	pb "github.com/Rakshit-gen/nucladb/proto/nucladbv1"
)

// version is set at release time with -ldflags "-X main.version=...".
var version = "dev"

func main() {
	if len(os.Args) < 2 {
		printUsage()
		os.Exit(1)
	}

	addr := os.Getenv("NUCLADB_ADDR")
	if addr == "" {
		addr = "localhost:9090"
	}

	cmd := os.Args[1]
	args := os.Args[2:]

	var err error
	switch cmd {
	case "create-tenant":
		err = runCreateTenant(addr, args)
	case "insert":
		err = runInsert(addr, args)
	case "batch-upsert":
		err = runBatchUpsert(addr, args)
	case "search":
		err = runSearch(addr, args)
	case "delete":
		err = runDelete(addr, args)
	case "get":
		err = runGet(addr, args)
	case "update-metadata":
		err = runUpdateMetadata(addr, args)
	case "list":
		err = runList(addr, args)
	case "count":
		err = runCount(addr, args)
	case "tenants":
		err = runTenants(addr, args)
	case "delete-tenant":
		err = runDeleteTenant(addr, args)
	case "set-quota":
		err = runSetQuota(addr, args)
	case "create-key":
		err = runCreateKey(addr, args)
	case "keys":
		err = runKeys(addr, args)
	case "revoke-key":
		err = runRevokeKey(addr, args)
	case "ping":
		err = runPing(addr, args)
	case "quickstart":
		err = runQuickstart(args)
	case "version":
		fmt.Println("nucladb-cli", version)
	case "completion":
		err = runCompletion(args)
	case "-h", "--help", "help":
		printUsage()
		return
	default:
		fmt.Fprintf(os.Stderr, "nucladb-cli: unknown command %q\n\n", cmd)
		printUsage()
		os.Exit(1)
	}

	if err != nil {
		if status.Code(err) == codes.Unavailable {
			fmt.Fprintf(os.Stderr, "nucladb-cli: can't reach a server at %s.\n", addr)
			fmt.Fprintln(os.Stderr, "  Try \"nucladb-cli quickstart\" for an instant throwaway server,")
			fmt.Fprintln(os.Stderr, "  or start one yourself: nucladbd -data-dir=./data")
		} else {
			fmt.Fprintf(os.Stderr, "nucladb-cli: %v\n", err)
		}
		os.Exit(1)
	}
}

func printUsage() {
	fmt.Fprint(os.Stderr, `nucladb-cli: command-line client for NuclaDB

Usage:
  nucladb-cli <command> [flags]

Commands:
  quickstart     Spin up a local server, run a demo, then keep it up so you can try more
  create-tenant    Provision a new tenant with an optional storage/rate quota
  tenants          List tenants with their usage and settings
  set-quota        Change a tenant's storage/rate quota
  delete-tenant    Drop a tenant and all its data
  create-key       Issue an API key (admin key needed); prints it once
  keys             List issued API keys (never the keys themselves)
  revoke-key       Revoke an issued API key by id
  insert           Insert or update a single vector
  batch-upsert     Insert or update many vectors from a JSON file
  get              Read one vector and its metadata
  update-metadata  Replace a vector's metadata, keeping the vector
  list             Print every stored id
  count            Print how many vectors are stored
  search           Find the nearest neighbors of a query vector
  delete           Delete a vector by id
  ping           Check that the server is reachable
  version        Print the version
  completion     Print a shell completion script (bash, zsh, or fish)

All data commands accept -tenant to scope the operation to a tenant other
than the reserved "default" one, and -json to print machine-readable
output instead of the human-friendly default (handy for piping into jq).

Environment:
  NUCLADB_ADDR     Server address (default localhost:9090)
  NUCLADB_API_KEY  API key sent with every call, for a server run with -api-keys
  NUCLADB_TLS      Set to 1 to connect over TLS
  NUCLADB_CA       CA certificate file to trust (implies TLS), such as a cluster's ca.pem

New here? Run "nucladb-cli quickstart", no server or flags needed.
Run "nucladb-cli <command> -h" for command-specific flags.
Full reference: docs/cli.md
`)
}

// dial connects to addr. NUCLADB_API_KEY, if set, is sent with every call;
// NUCLADB_TLS=1 connects over TLS using the system's root certificates,
// and NUCLADB_CA over TLS trusting that CA file instead.
func dial(addr string) (*grpc.ClientConn, error) {
	creds := insecure.NewCredentials()
	if ca := os.Getenv("NUCLADB_CA"); ca != "" {
		pem, err := os.ReadFile(ca)
		if err != nil {
			return nil, err
		}
		pool := x509.NewCertPool()
		if !pool.AppendCertsFromPEM(pem) {
			return nil, fmt.Errorf("NUCLADB_CA: no certificate in %s", ca)
		}
		creds = credentials.NewTLS(&tls.Config{RootCAs: pool})
	} else if os.Getenv("NUCLADB_TLS") == "1" {
		creds = credentials.NewTLS(&tls.Config{})
	}
	opts := []grpc.DialOption{grpc.WithTransportCredentials(creds)}
	if key := os.Getenv("NUCLADB_API_KEY"); key != "" {
		opts = append(opts, grpc.WithUnaryInterceptor(func(ctx context.Context, method string, req, reply any, cc *grpc.ClientConn, invoker grpc.UnaryInvoker, callOpts ...grpc.CallOption) error {
			ctx = metadata.AppendToOutgoingContext(ctx, "authorization", "Bearer "+key)
			return invoker(ctx, method, req, reply, cc, callOpts...)
		}))
	}
	return grpc.NewClient(addr, opts...)
}

func ctxWithTimeout() (context.Context, context.CancelFunc) {
	return context.WithTimeout(context.Background(), 10*time.Second)
}

func parseVector(s string) ([]float32, error) {
	parts := strings.Split(s, ",")
	out := make([]float32, len(parts))
	for i, p := range parts {
		f, err := strconv.ParseFloat(strings.TrimSpace(p), 32)
		if err != nil {
			return nil, fmt.Errorf("invalid vector component %q: %w", p, err)
		}
		out[i] = float32(f)
	}
	return out, nil
}

func parseKV(pairs []string) map[string]string {
	if len(pairs) == 0 {
		return nil
	}
	m := make(map[string]string, len(pairs))
	for _, p := range pairs {
		k, v, ok := strings.Cut(p, "=")
		if !ok {
			continue
		}
		m[k] = v
	}
	return m
}

func printJSON(v any) error {
	enc := json.NewEncoder(os.Stdout)
	enc.SetIndent("", "  ")
	return enc.Encode(v)
}

type kvFlags []string

func (k *kvFlags) String() string { return strings.Join(*k, ",") }
func (k *kvFlags) Set(v string) error {
	*k = append(*k, v)
	return nil
}

func runCreateTenant(addr string, args []string) error {
	fs := flag.NewFlagSet("create-tenant", flag.ExitOnError)
	id := fs.String("id", "", "tenant id (required)")
	maxVectors := fs.Int64("max-vectors", 0, "storage quota: max vectors this tenant may hold (0 = unlimited)")
	maxQPS := fs.Float64("max-qps", 0, "rate limit: max requests/sec for this tenant (0 = unlimited)")
	dim := fs.Int("dim", 0, "vector dimension (0 = the server's -dim)")
	metricFlag := fs.String("metric", "", "cosine, l2 or dot (default: the server's -metric)")
	index := fs.String("index", "", "hnsw, sq8 or pq (default: the server's -index)")
	jsonOut := fs.Bool("json", false, "print machine-readable JSON instead of a human-friendly line")
	_ = fs.Parse(args) // flag.ExitOnError means Parse never returns on error

	if *id == "" {
		return fmt.Errorf("create-tenant: -id is required")
	}
	metric, err := parseMetric(*metricFlag)
	if err != nil {
		return err
	}

	conn, err := dial(addr)
	if err != nil {
		return err
	}
	defer func() { _ = conn.Close() }()
	client := pb.NewNuclaDBClient(conn)

	ctx, cancel := ctxWithTimeout()
	defer cancel()
	_, err = client.CreateTenant(ctx, &pb.CreateTenantRequest{
		TenantId: *id,
		Quota:    &pb.TenantQuota{MaxVectors: *maxVectors, MaxQps: *maxQPS},
		Dim:      int32(*dim),
		Metric:   metric,
		Index:    *index,
	})
	if err != nil {
		return err
	}
	if *jsonOut {
		return printJSON(map[string]string{"tenant_id": *id})
	}
	fmt.Printf("created tenant %q\n", *id)
	return nil
}

func runInsert(addr string, args []string) error {
	fs := flag.NewFlagSet("insert", flag.ExitOnError)
	id := fs.String("id", "", "vector id (decimal uint64, required)")
	vec := fs.String("vector", "", "comma-separated float32 values, e.g. 0.1,0.2,0.3 (required)")
	tenant := fs.String("tenant", "", "tenant id (default: the reserved \"default\" tenant)")
	var meta kvFlags
	fs.Var(&meta, "meta", "metadata key=value pair; repeatable")
	jsonOut := fs.Bool("json", false, "print machine-readable JSON instead of a human-friendly line")
	_ = fs.Parse(args) // flag.ExitOnError means Parse never returns on error

	if *id == "" || *vec == "" {
		return fmt.Errorf("insert: -id and -vector are required")
	}
	values, err := parseVector(*vec)
	if err != nil {
		return err
	}

	conn, err := dial(addr)
	if err != nil {
		return err
	}
	defer func() { _ = conn.Close() }()
	client := pb.NewNuclaDBClient(conn)

	ctx, cancel := ctxWithTimeout()
	defer cancel()
	resp, err := client.Insert(ctx, &pb.InsertRequest{Vector: &pb.Vector{
		Id: *id, Values: values, Metadata: parseKV(meta), TenantId: *tenant,
	}})
	if err != nil {
		return err
	}
	if *jsonOut {
		return printJSON(map[string]string{"id": resp.GetId()})
	}
	fmt.Printf("inserted id=%s\n", resp.GetId())
	return nil
}

func runBatchUpsert(addr string, args []string) error {
	fs := flag.NewFlagSet("batch-upsert", flag.ExitOnError)
	file := fs.String("file", "", `path to a JSON file: [{"id":"1","values":[0.1,0.2],"metadata":{"k":"v"}}, ...] (required)`)
	tenant := fs.String("tenant", "", "tenant id applied to every item that doesn't set its own \"tenant_id\"")
	jsonOut := fs.Bool("json", false, "print machine-readable JSON instead of a human-friendly line")
	_ = fs.Parse(args) // flag.ExitOnError means Parse never returns on error

	if *file == "" {
		return fmt.Errorf("batch-upsert: -file is required")
	}
	b, err := os.ReadFile(*file)
	if err != nil {
		return err
	}
	var items []struct {
		ID       string            `json:"id"`
		Values   []float32         `json:"values"`
		Metadata map[string]string `json:"metadata"`
		TenantID string            `json:"tenant_id"`
	}
	if err := json.Unmarshal(b, &items); err != nil {
		return fmt.Errorf("parsing %s: %w", *file, err)
	}

	vectors := make([]*pb.Vector, len(items))
	for i, it := range items {
		tenantID := it.TenantID
		if tenantID == "" {
			tenantID = *tenant
		}
		vectors[i] = &pb.Vector{Id: it.ID, Values: it.Values, Metadata: it.Metadata, TenantId: tenantID}
	}

	conn, err := dial(addr)
	if err != nil {
		return err
	}
	defer func() { _ = conn.Close() }()
	client := pb.NewNuclaDBClient(conn)

	ctx, cancel := ctxWithTimeout()
	defer cancel()
	resp, err := client.BatchUpsert(ctx, &pb.BatchUpsertRequest{Vectors: vectors})
	if err != nil {
		return err
	}
	if *jsonOut {
		return printJSON(map[string]int64{"upserted": resp.GetUpserted()})
	}
	fmt.Printf("upserted %d vectors\n", resp.GetUpserted())
	return nil
}

func runSearch(addr string, args []string) error {
	fs := flag.NewFlagSet("search", flag.ExitOnError)
	vec := fs.String("vector", "", "comma-separated float32 query vector (required)")
	topK := fs.Int("top-k", 10, "number of nearest neighbors to return")
	ef := fs.Int("ef", 0, "candidate beam width (0 = use top-k)")
	tenant := fs.String("tenant", "", "tenant id (default: the reserved \"default\" tenant)")
	var filters kvFlags
	fs.Var(&filters, "filter", "metadata key=value the result must match; repeatable")
	var where kvFlags
	fs.Var(&where, "where", "filter as key:op[:value], e.g. year:gte:2024 or team:in:a,b; repeatable")
	jsonOut := fs.Bool("json", false, "print machine-readable JSON instead of one line per match")
	_ = fs.Parse(args) // flag.ExitOnError means Parse never returns on error

	if *vec == "" {
		return fmt.Errorf("search: -vector is required")
	}
	query, err := parseVector(*vec)
	if err != nil {
		return err
	}

	var pbFilters []*pb.MetadataFilter
	for k, v := range parseKV(filters) {
		pbFilters = append(pbFilters, &pb.MetadataFilter{Key: k, Value: v})
	}
	for _, w := range where {
		f, err := parseWhere(w)
		if err != nil {
			return err
		}
		pbFilters = append(pbFilters, f)
	}

	conn, err := dial(addr)
	if err != nil {
		return err
	}
	defer func() { _ = conn.Close() }()
	client := pb.NewNuclaDBClient(conn)

	ctx, cancel := ctxWithTimeout()
	defer cancel()
	resp, err := client.Search(ctx, &pb.SearchRequest{
		Query: query, TopK: int32(*topK), EfSearch: int32(*ef), Filters: pbFilters, TenantId: *tenant,
	})
	if err != nil {
		return err
	}
	if *jsonOut {
		type match struct {
			ID       string            `json:"id"`
			Score    float32           `json:"score"`
			Metadata map[string]string `json:"metadata,omitempty"`
		}
		matches := make([]match, 0, len(resp.GetMatches()))
		for _, m := range resp.GetMatches() {
			matches = append(matches, match{ID: m.GetId(), Score: m.GetScore(), Metadata: m.GetMetadata()})
		}
		return printJSON(matches)
	}
	for _, m := range resp.GetMatches() {
		fmt.Printf("%s\tscore=%.6f\t%v\n", m.GetId(), m.GetScore(), m.GetMetadata())
	}
	return nil
}

func runDelete(addr string, args []string) error {
	fs := flag.NewFlagSet("delete", flag.ExitOnError)
	id := fs.String("id", "", "vector id to delete (required)")
	tenant := fs.String("tenant", "", "tenant id (default: the reserved \"default\" tenant)")
	jsonOut := fs.Bool("json", false, "print machine-readable JSON instead of a human-friendly line")
	_ = fs.Parse(args) // flag.ExitOnError means Parse never returns on error

	if *id == "" {
		return fmt.Errorf("delete: -id is required")
	}

	conn, err := dial(addr)
	if err != nil {
		return err
	}
	defer func() { _ = conn.Close() }()
	client := pb.NewNuclaDBClient(conn)

	ctx, cancel := ctxWithTimeout()
	defer cancel()
	resp, err := client.Delete(ctx, &pb.DeleteRequest{Id: *id, TenantId: *tenant})
	if err != nil {
		return err
	}
	if *jsonOut {
		return printJSON(map[string]any{"id": *id, "deleted": resp.GetDeleted()})
	}
	fmt.Printf("deleted=%v\n", resp.GetDeleted())
	return nil
}

func runPing(addr string, args []string) error {
	fs := flag.NewFlagSet("ping", flag.ExitOnError)
	jsonOut := fs.Bool("json", false, "print machine-readable JSON instead of a human-friendly line")
	_ = fs.Parse(args) // flag.ExitOnError means Parse never returns on error

	conn, err := dial(addr)
	if err != nil {
		return err
	}
	defer func() { _ = conn.Close() }()
	client := healthpb.NewHealthClient(conn)

	ctx, cancel := ctxWithTimeout()
	defer cancel()
	resp, err := client.Check(ctx, &healthpb.HealthCheckRequest{})
	if err != nil {
		return err
	}
	if resp.GetStatus() != healthpb.HealthCheckResponse_SERVING {
		return fmt.Errorf("server reports status %s", resp.GetStatus())
	}
	if *jsonOut {
		return printJSON(map[string]string{"status": "ok"})
	}
	fmt.Println("ok")
	return nil
}
