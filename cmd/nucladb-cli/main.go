// Command nucladb-cli is a thin gRPC client for driving a running nucladbd
// instance from the terminal: vector reads and writes, search, and tenant
// admin. Every subcommand and flag is documented
// in docs/cli.md — this binary's --help output and that file are kept in
// sync by hand, so update both when a command changes.
package main

import (
	"bufio"
	"cmp"
	"context"
	"crypto/tls"
	"crypto/x509"
	"encoding/json"
	"flag"
	"fmt"
	"io"
	"os"
	"sort"
	"strconv"
	"strings"
	"text/tabwriter"
	"time"

	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials"
	"google.golang.org/grpc/credentials/insecure"
	healthpb "google.golang.org/grpc/health/grpc_health_v1"
	"google.golang.org/grpc/metadata"
	"google.golang.org/grpc/status"

	"github.com/Rakshit-gen/nucladb/internal/engine"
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
	argv := os.Args[1:]
	// -addr host:port (or --addr=host:port) before the command overrides
	// NUCLADB_ADDR.
	for len(argv) > 0 && strings.HasPrefix(argv[0], "-") {
		name, val, hasVal := strings.Cut(strings.TrimLeft(argv[0], "-"), "=")
		if name != "addr" || (!hasVal && len(argv) < 2) {
			break
		}
		if hasVal {
			addr, argv = val, argv[1:]
		} else {
			addr, argv = argv[1], argv[2:]
		}
	}
	if len(argv) == 0 {
		printUsage()
		os.Exit(1)
	}

	cmd := argv[0]
	args := argv[1:]

	var err error
	switch cmd {
	case "create-tenant":
		err = runCreateTenant(addr, args)
	case "insert":
		err = runInsert(addr, args)
	case "batch-upsert", "import":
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
		fmt.Fprintf(os.Stderr, "nucladb-cli: unknown command %q\n", cmd)
		if s := suggest(cmd); len(s) > 0 {
			fmt.Fprintf(os.Stderr, "Did you mean: %s?\n", strings.Join(s, ", "))
		}
		fmt.Fprintln(os.Stderr, "Run \"nucladb-cli help\" to see every command.")
		os.Exit(1)
	}

	if err != nil {
		if connFailure(err) {
			fmt.Fprintf(os.Stderr, "nucladb-cli: can't reach a server at %s.\n", addr)
			fmt.Fprintln(os.Stderr, "  Start one with \"nucladbd\" (data goes to ./data),")
			fmt.Fprintln(os.Stderr, "  or try \"nucladb-cli quickstart\" for a throwaway one.")
		} else {
			fmt.Fprintf(os.Stderr, "nucladb-cli: %s\n", errorText(err))
			if h := hint(err); h != "" {
				fmt.Fprintf(os.Stderr, "  %s\n", h)
			}
		}
		os.Exit(1)
	}
}

func printUsage() {
	fmt.Fprint(os.Stderr, `nucladb-cli: command-line client for NuclaDB

Usage:
  nucladb-cli [-addr host:port] <command> [arguments] [flags]

Start a server first with "nucladbd" (no flags needed), or run
"nucladb-cli quickstart" for a throwaway one with a short demo.

Vectors:
  insert <id> <vector> [key=value ...]   Add or replace a vector
  import <file|->                        Add many from JSON or JSON lines
  search <vector>                        Find the closest vectors
  get <id>                               Show one vector and its metadata
  delete <id>                            Delete a vector
  update-metadata <id> [key=value ...]   Replace a vector's metadata
  list                                   Print every id
  count                                  Print how many vectors there are

Tenants (separate collections, each with its own size and metric):
  tenants                                List tenants and their settings
  create-tenant <name>                   Make one (-dim, -metric, -index)
  set-quota <name>                       Limit its size or request rate
  delete-tenant <name>                   Drop it and all its data

API keys (need an admin key):
  create-key, keys, revoke-key <key-id>

Other:
  quickstart, ping, version, completion <bash|zsh|fish>

Examples:
  nucladb-cli insert 1 0.1,0.2,0.3 title=hello -tenant docs
  nucladb-cli search "[0.1, 0.2, 0.3]" -tenant docs -top-k 5
  nucladb-cli search 0.1,0.2,0.3 -tenant docs -where year:gte:2024
  cat vectors.jsonl | nucladb-cli import - -tenant docs

Inserting into a tenant that doesn't exist yet creates it, sized for the
vector. Without -tenant, commands use the "default" tenant, whose size is
the server's -dim (128 unless set). Most commands take -json for output
you can pipe into jq.

Environment:
  NUCLADB_ADDR     Server address (default localhost:9090)
  NUCLADB_API_KEY  API key sent with every call, for a server run with keys
  NUCLADB_TLS      Set to 1 to connect over TLS
  NUCLADB_CA       CA certificate file to trust (turns on TLS), such as a cluster's ca.pem

"nucladb-cli <command> -h" lists a command's flags. Full reference: docs/cli.md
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

// parseVector reads 0.1,0.2,0.3, also with spaces or [brackets].
func parseVector(s string) ([]float32, error) {
	s = strings.Trim(strings.TrimSpace(s), "[]")
	parts := strings.FieldsFunc(s, func(r rune) bool { return r == ',' || r == ' ' })
	if len(parts) == 0 {
		return nil, fmt.Errorf("empty vector: want numbers like 0.1,0.2,0.3")
	}
	out := make([]float32, len(parts))
	for i, p := range parts {
		f, err := strconv.ParseFloat(p, 32)
		if err != nil {
			return nil, fmt.Errorf("vector value %q is not a number", p)
		}
		out[i] = float32(f)
	}
	return out, nil
}

// printGroups prints grouped search results, one row per match.
func printGroups(groups []*pb.Group, jsonOut bool) error {
	if jsonOut {
		type match struct {
			ID       string          `json:"id"`
			Score    float32         `json:"score"`
			Metadata engine.Metadata `json:"metadata,omitempty"`
		}
		type group struct {
			Key     string  `json:"key"`
			Matches []match `json:"matches"`
		}
		out := make([]group, 0, len(groups))
		for _, g := range groups {
			ms := make([]match, 0, len(g.GetMatches()))
			for _, m := range g.GetMatches() {
				ms = append(ms, match{ID: m.GetId(), Score: m.GetScore(), Metadata: m.GetMetadata()})
			}
			out = append(out, group{Key: g.GetKey(), Matches: ms})
		}
		return printJSON(out)
	}
	if len(groups) == 0 {
		fmt.Println("no matches")
		return nil
	}
	tw := tabwriter.NewWriter(os.Stdout, 0, 0, 2, ' ', 0)
	fmt.Fprintln(tw, "GROUP\tID\tSCORE\tMETADATA")
	for _, g := range groups {
		for _, m := range g.GetMatches() {
			fmt.Fprintf(tw, "%s\t%s\t%.6f\t%s\n", g.GetKey(), m.GetId(), m.GetScore(), metaString(m.GetMetadata()))
		}
	}
	return tw.Flush()
}

// parseNamed reads name=numbers pairs as named vectors.
func parseNamed(pairs []string) (map[string]*pb.DenseVector, error) {
	if len(pairs) == 0 {
		return nil, nil
	}
	out := make(map[string]*pb.DenseVector, len(pairs))
	for _, p := range pairs {
		name, nums, ok := strings.Cut(p, "=")
		if !ok || name == "" {
			return nil, fmt.Errorf("named vector %q: want name=numbers, like title=0.1,0.2", p)
		}
		v, err := parseVector(nums)
		if err != nil {
			return nil, fmt.Errorf("named vector %q: %w", name, err)
		}
		out[name] = &pb.DenseVector{Values: v}
	}
	return out, nil
}

// parseSparse reads "3:0.5,9:1.2" as a sparse vector; "" is none.
func parseSparse(s string) (*pb.SparseVector, error) {
	if strings.TrimSpace(s) == "" {
		return nil, nil
	}
	sv := &pb.SparseVector{}
	for _, pair := range strings.FieldsFunc(s, func(r rune) bool { return r == ',' || r == ' ' }) {
		i, v, ok := strings.Cut(pair, ":")
		idx, err1 := strconv.ParseUint(i, 10, 32)
		val, err2 := strconv.ParseFloat(v, 32)
		if !ok || err1 != nil || err2 != nil {
			return nil, fmt.Errorf("sparse entry %q: want index:value, like 3:0.5", pair)
		}
		sv.Indices = append(sv.Indices, uint32(idx))
		sv.Values = append(sv.Values, float32(val))
	}
	return sv, nil
}

// parseKV reads key=value pairs, where value is a string, and
// key:=value pairs, where value is JSON: year:=2024, draft:=true,
// tags:='["go","db"]'.
func parseKV(pairs []string) (map[string]string, error) {
	if len(pairs) == 0 {
		return nil, nil
	}
	m := make(map[string]string, len(pairs))
	for _, p := range pairs {
		k, v, ok := strings.Cut(p, "=")
		if !ok {
			return nil, fmt.Errorf("metadata %q: want key=value", p)
		}
		if typed, found := strings.CutSuffix(k, ":"); found {
			s, err := engine.ValueFromJSON(json.RawMessage(v))
			if err != nil {
				return nil, fmt.Errorf("%s: %w", p, err)
			}
			k, v = typed, s
		}
		m[k] = v
	}
	return m, nil
}

// parseFilter reads a -filter pair. key:=value is accepted the same as
// key=value, since filters compare the text form ("2024", "true").
func parseFilter(p string) (*pb.MetadataFilter, error) {
	k, v, ok := strings.Cut(p, "=")
	if !ok {
		return nil, fmt.Errorf("-filter %q: want key=value", p)
	}
	if typed, found := strings.CutSuffix(k, ":"); found {
		var f engine.FilterValue
		if err := f.UnmarshalJSON([]byte(v)); err != nil {
			return nil, fmt.Errorf("%s: %w", p, err)
		}
		k, v = typed, string(f)
	}
	return &pb.MetadataFilter{Key: k, Value: v}, nil
}

// kvArgs checks that every positional argument is key=value.
func kvArgs(pos []string) ([]string, error) {
	for _, p := range pos {
		if !strings.Contains(p, "=") {
			return nil, fmt.Errorf("unexpected argument %q: metadata goes as key=value", p)
		}
	}
	return pos, nil
}

// metaString formats metadata as sorted key=value pairs, typed values
// as JSON (year=2024 tags=["go","db"]).
func metaString(m map[string]string) string {
	keys := make([]string, 0, len(m))
	for k := range m {
		keys = append(keys, k)
	}
	sort.Strings(keys)
	parts := make([]string, len(keys))
	for i, k := range keys {
		v := m[k]
		if kind, _, _ := engine.Decode(v); kind != engine.KindString {
			b, _ := json.Marshal(engine.JSONValue(v))
			v = string(b)
		}
		parts[i] = k + "=" + v
	}
	return strings.Join(parts, " ")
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
	id := fs.String("id", "", "tenant name (or give it as the first argument)")
	maxVectors := fs.Int64("max-vectors", 0, "storage quota: max vectors this tenant may hold (0 = unlimited)")
	maxQPS := fs.Float64("max-qps", 0, "rate limit: max requests/sec for this tenant (0 = unlimited)")
	dim := fs.Int("dim", 0, "vector length (0 = the server's -dim)")
	metricFlag := fs.String("metric", "", "cosine, l2 or dot (default: the server's -metric)")
	index := fs.String("index", "", "hnsw, sq8 or pq (default: the server's -index)")
	fsync := fs.String("fsync", "", "always (default: every write on disk before it's confirmed) or interval (faster; a crash can lose the last few ms of writes)")
	jsonOut := fs.Bool("json", false, "print machine-readable JSON instead of a human-friendly line")
	pos := parseArgs(fs, args)

	name, err := oneArg(*id, pos)
	if err != nil {
		return err
	}
	if name == "" {
		return usageError("create-tenant <name> [-dim N] [-metric cosine|l2|dot] [-index hnsw|sq8|pq]")
	}
	metric, err := parseMetric(*metricFlag)
	if err != nil {
		return err
	}
	return withClient(addr, func(ctx context.Context, c pb.NuclaDBClient) error {
		_, err := c.CreateTenant(ctx, &pb.CreateTenantRequest{
			TenantId: name,
			Quota:    &pb.TenantQuota{MaxVectors: *maxVectors, MaxQps: *maxQPS},
			Dim:      int32(*dim),
			Metric:   metric,
			Index:    *index,
			Fsync:    *fsync,
		})
		if err != nil {
			return err
		}
		if *jsonOut {
			return printJSON(map[string]string{"tenant_id": name})
		}
		// Say what it got, since unset settings come from the server.
		if list, err := c.ListTenants(ctx, &pb.ListTenantsRequest{}); err == nil {
			for _, t := range list.GetTenants() {
				if t.GetTenantId() == name {
					fmt.Printf("created tenant %q: %d dims, %s, %s index\n", name, t.GetDim(), metricName(t.GetMetric()), t.GetIndex())
					return nil
				}
			}
		}
		fmt.Printf("created tenant %q\n", name)
		return nil
	})
}

// autoCreateTenant creates tenant, sized for vectors of length dim, when
// err says it doesn't exist. It reports whether it did, so the caller
// retries.
func autoCreateTenant(ctx context.Context, c pb.NuclaDBClient, err error, tenant string, dim int) bool {
	if tenant == "" || status.Code(err) != codes.NotFound || !strings.Contains(strings.ToLower(errorText(err)), "tenant") {
		return false
	}
	if _, cerr := c.CreateTenant(ctx, &pb.CreateTenantRequest{TenantId: tenant, Dim: int32(dim)}); cerr != nil {
		return false
	}
	fmt.Fprintf(os.Stderr, "created tenant %q for %d-number vectors (server's default metric and index)\n", tenant, dim)
	return true
}

func runInsert(addr string, args []string) error {
	fs := flag.NewFlagSet("insert", flag.ExitOnError)
	id := fs.String("id", "", "vector id: any string up to 512 bytes (or the first argument)")
	vec := fs.String("vector", "", "numbers like 0.1,0.2,0.3 (or the second argument)")
	tenant := fs.String("tenant", "", "tenant to write to; created if it doesn't exist (default: \"default\")")
	var meta kvFlags
	fs.Var(&meta, "meta", "metadata key=value pair; repeatable (or key=value arguments after the vector)")
	text := fs.String("text", "", "text for keyword search")
	sparse := fs.String("sparse", "", "sparse vector as index:value pairs, e.g. 3:0.5,9:1.2")
	var named kvFlags
	fs.Var(&named, "named", "named vector as name=numbers, e.g. title=0.1,0.2; repeatable")
	jsonOut := fs.Bool("json", false, "print machine-readable JSON instead of a human-friendly line")
	pos := parseArgs(fs, args)

	idv := orArg(*id, pos)
	if *id == "" && len(pos) > 0 {
		pos = pos[1:]
	}
	vecv := orArg(*vec, pos)
	if *vec == "" && len(pos) > 0 {
		pos = pos[1:]
	}
	if idv == "" || vecv == "" {
		return usageError("insert <id> <vector> [key=value ...] [-tenant name]")
	}
	values, err := parseVector(vecv)
	if err != nil {
		return err
	}
	extra, err := kvArgs(pos)
	if err != nil {
		return err
	}
	meta = append(meta, extra...)

	return withClient(addr, func(ctx context.Context, c pb.NuclaDBClient) error {
		md, err := parseKV(meta)
		if err != nil {
			return err
		}
		sv, err := parseSparse(*sparse)
		if err != nil {
			return err
		}
		nv, err := parseNamed(named)
		if err != nil {
			return err
		}
		req := &pb.InsertRequest{Vector: &pb.Vector{Id: idv, Values: values, Metadata: md, TenantId: *tenant, Text: *text, Sparse: sv, NamedVectors: nv}}
		resp, err := c.Insert(ctx, req)
		if autoCreateTenant(ctx, c, err, *tenant, len(values)) {
			resp, err = c.Insert(ctx, req)
		}
		if err != nil {
			return err
		}
		if *jsonOut {
			return printJSON(map[string]string{"id": resp.GetId()})
		}
		fmt.Printf("inserted id=%s\n", resp.GetId())
		return nil
	})
}

// importItem is one vector in an import file.
type importItem struct {
	ID       string          `json:"id"`
	Values   []float32       `json:"values"`
	Vector   []float32       `json:"vector"` // accepted as a synonym for values
	Metadata engine.Metadata `json:"metadata"`
	TenantID string          `json:"tenant_id"`
	Text     string          `json:"text"`
	Sparse   *struct {
		Indices []uint32  `json:"indices"`
		Values  []float32 `json:"values"`
	} `json:"sparse"`
	NamedVectors map[string][]float32 `json:"named_vectors"`
}

// pb is it as a request vector; tenant is used if it names none.
func (it *importItem) pb(tenant string) *pb.Vector {
	v := &pb.Vector{Id: it.ID, Values: it.Values, Metadata: it.Metadata, TenantId: cmp.Or(it.TenantID, tenant), Text: it.Text}
	if it.Sparse != nil {
		v.Sparse = &pb.SparseVector{Indices: it.Sparse.Indices, Values: it.Sparse.Values}
	}
	if len(it.NamedVectors) > 0 {
		v.NamedVectors = make(map[string]*pb.DenseVector, len(it.NamedVectors))
		for name, vals := range it.NamedVectors {
			v.NamedVectors[name] = &pb.DenseVector{Values: vals}
		}
	}
	return v
}

// readItems reads a JSON array of items, or one item per line (JSON
// lines), from path, or from stdin when path is "-".
func readItems(path string) ([]importItem, error) {
	var r io.Reader = os.Stdin
	if path != "-" {
		f, err := os.Open(path)
		if err != nil {
			return nil, err
		}
		defer func() { _ = f.Close() }()
		r = f
	}
	br := bufio.NewReader(r)
	first, err := firstNonSpace(br)
	if err != nil {
		return nil, fmt.Errorf("%s is empty", path)
	}
	var items []importItem
	dec := json.NewDecoder(br)
	if first == '[' {
		if err := dec.Decode(&items); err != nil {
			return nil, fmt.Errorf("parsing %s: %w", path, err)
		}
		for i := range items {
			if err := items[i].check(path, i+1); err != nil {
				return nil, err
			}
		}
		return items, nil
	}
	for n := 1; ; n++ {
		var it importItem
		if err := dec.Decode(&it); err == io.EOF {
			return items, nil
		} else if err != nil {
			return nil, fmt.Errorf("parsing %s, item %d: %w", path, n, err)
		}
		if err := it.check(path, n); err != nil {
			return nil, err
		}
		items = append(items, it)
	}
}

// check fills Values from Vector and rejects an item with neither.
func (it *importItem) check(path string, n int) error {
	if len(it.Values) == 0 {
		it.Values = it.Vector
	}
	if len(it.Values) == 0 {
		return fmt.Errorf("%s, item %d (id %q): no vector; give its numbers as \"vector\": [...]", path, n, it.ID)
	}
	return nil
}

// firstNonSpace peeks at the first byte that isn't white space.
func firstNonSpace(br *bufio.Reader) (byte, error) {
	for {
		b, err := br.ReadByte()
		if err != nil {
			return 0, err
		}
		if b != ' ' && b != '\n' && b != '\r' && b != '\t' {
			return b, br.UnreadByte()
		}
	}
}

func runBatchUpsert(addr string, args []string) error {
	fs := flag.NewFlagSet("import", flag.ExitOnError)
	file := fs.String("file", "", `JSON array [{"id":"1","values":[0.1,0.2],"metadata":{"k":"v"}}, ...] or one such object per line; "-" reads stdin (or the first argument)`)
	tenant := fs.String("tenant", "", "tenant for items without their own \"tenant_id\"; created if it doesn't exist")
	batch := fs.Int("batch", 1000, "vectors sent per request")
	jsonOut := fs.Bool("json", false, "print machine-readable JSON instead of a human-friendly line")
	pos := parseArgs(fs, args)

	path, err := oneArg(*file, pos)
	if err != nil {
		return err
	}
	if path == "" {
		return usageError("import <file.json|file.jsonl|-> [-tenant name]")
	}
	items, err := readItems(path)
	if err != nil {
		return err
	}
	if len(items) == 0 {
		return fmt.Errorf("%s has no vectors", path)
	}
	vectors := make([]*pb.Vector, len(items))
	for i := range items {
		vectors[i] = items[i].pb(*tenant)
	}

	conn, err := dial(addr)
	if err != nil {
		return err
	}
	defer func() { _ = conn.Close() }()
	c := pb.NewNuclaDBClient(conn)
	size := max(1, *batch)
	var done int64
	for start := 0; start < len(vectors); start += size {
		chunk := vectors[start:min(start+size, len(vectors))]
		ctx, cancel := ctxWithTimeout()
		resp, err := c.BatchUpsert(ctx, &pb.BatchUpsertRequest{Vectors: chunk})
		if start == 0 && autoCreateTenant(ctx, c, err, *tenant, len(chunk[0].GetValues())) {
			resp, err = c.BatchUpsert(ctx, &pb.BatchUpsertRequest{Vectors: chunk})
		}
		cancel()
		if err != nil {
			if done > 0 {
				fmt.Fprintf(os.Stderr, "stopped after %d of %d vectors\n", done, len(vectors))
			}
			return err
		}
		done += resp.GetUpserted()
		if len(vectors) > size && !*jsonOut {
			fmt.Fprintf(os.Stderr, "\r%d / %d", done, len(vectors))
		}
	}
	if len(vectors) > size && !*jsonOut {
		fmt.Fprintln(os.Stderr)
	}
	if *jsonOut {
		return printJSON(map[string]int64{"upserted": done})
	}
	fmt.Printf("upserted %d vectors\n", done)
	return nil
}

func runSearch(addr string, args []string) error {
	fs := flag.NewFlagSet("search", flag.ExitOnError)
	vec := fs.String("vector", "", "query numbers like 0.1,0.2,0.3 (or the first argument)")
	topK := fs.Int("top-k", 10, "how many results to return")
	fs.IntVar(topK, "k", 10, "short for -top-k")
	ef := fs.Int("ef", 0, "how hard to look: higher finds more true matches, slower (0 = top-k)")
	tenant := fs.String("tenant", "", "tenant to search (default: \"default\")")
	var filters kvFlags
	fs.Var(&filters, "filter", "metadata key=value the result must match; repeatable")
	var where kvFlags
	fs.Var(&where, "where", "filter as key:op[:value], e.g. year:gte:2024 or team:in:a,b; repeatable")
	maxScore := fs.String("max-score", "", "drop matches scored above this distance, e.g. 0.3")
	withVectors := fs.Bool("with-vectors", false, "show each match's stored vector")
	text := fs.String("text", "", "keyword query, ranked by BM25; with a vector, a hybrid search")
	sparse := fs.String("sparse", "", "sparse query as index:value pairs, e.g. 3:0.5,9:1.2")
	vectorName := fs.String("vector-name", "", "search the named vectors of this name instead of the main ones")
	groupBy := fs.String("group-by", "", "return the best matches per value of this metadata key; -k counts groups")
	groupSize := fs.Int("group-size", 1, "matches per group with -group-by")
	jsonOut := fs.Bool("json", false, "print machine-readable JSON instead of a table")
	pos := parseArgs(fs, args)

	vecv, err := oneArg(*vec, pos)
	if err != nil {
		return err
	}
	if vecv == "" && *text == "" && *sparse == "" {
		return usageError("search <vector> [-text words] [-sparse i:v,...] [-tenant name] [-k 10] [-where key:op:value]")
	}
	var query []float32
	if vecv != "" {
		if query, err = parseVector(vecv); err != nil {
			return err
		}
	}
	sparseQuery, err := parseSparse(*sparse)
	if err != nil {
		return err
	}

	pbFilters, err := cliFilters(filters, where)
	if err != nil {
		return err
	}

	var maxp *float32
	if *maxScore != "" {
		v, err := strconv.ParseFloat(*maxScore, 32)
		if err != nil {
			return fmt.Errorf("-max-score: %q is not a number", *maxScore)
		}
		f := float32(v)
		maxp = &f
	}

	return withClient(addr, func(ctx context.Context, c pb.NuclaDBClient) error {
		resp, err := c.Search(ctx, &pb.SearchRequest{
			Query: query, TopK: int32(*topK), EfSearch: int32(*ef), Filters: pbFilters, TenantId: *tenant,
			MaxScore: maxp, WithVectors: *withVectors,
			TextQuery: *text, SparseQuery: sparseQuery,
			GroupBy: *groupBy, GroupSize: int32(*groupSize), VectorName: *vectorName,
		})
		if err != nil {
			return err
		}
		if *groupBy != "" {
			return printGroups(resp.GetGroups(), *jsonOut)
		}
		if *jsonOut {
			type match struct {
				ID       string          `json:"id"`
				Score    float32         `json:"score"`
				Metadata engine.Metadata `json:"metadata,omitempty"`
				Values   []float32       `json:"values,omitempty"`
			}
			matches := make([]match, 0, len(resp.GetMatches()))
			for _, m := range resp.GetMatches() {
				matches = append(matches, match{ID: m.GetId(), Score: m.GetScore(), Metadata: m.GetMetadata(), Values: m.GetValues()})
			}
			return printJSON(matches)
		}
		if len(resp.GetMatches()) == 0 {
			fmt.Println("no matches")
			return nil
		}
		tw := tabwriter.NewWriter(os.Stdout, 0, 0, 2, ' ', 0)
		if *withVectors {
			fmt.Fprintln(tw, "#\tID\tSCORE\tVECTOR\tMETADATA")
		} else {
			fmt.Fprintln(tw, "#\tID\tSCORE\tMETADATA")
		}
		for i, m := range resp.GetMatches() {
			if *withVectors {
				fmt.Fprintf(tw, "%d\t%s\t%.6f\t%v\t%s\n", i+1, m.GetId(), m.GetScore(), m.GetValues(), metaString(m.GetMetadata()))
				continue
			}
			fmt.Fprintf(tw, "%d\t%s\t%.6f\t%s\n", i+1, m.GetId(), m.GetScore(), metaString(m.GetMetadata()))
		}
		return tw.Flush()
	})
}

func runDelete(addr string, args []string) error {
	fs := flag.NewFlagSet("delete", flag.ExitOnError)
	id := fs.String("id", "", "vector id to delete (or the first argument)")
	tenant := fs.String("tenant", "", "tenant (default: \"default\")")
	jsonOut := fs.Bool("json", false, "print machine-readable JSON instead of a human-friendly line")
	var filters, where kvFlags
	fs.Var(&filters, "filter", "delete every vector whose metadata has key=value; repeatable")
	fs.Var(&where, "where", "delete every vector matching key:op[:value], e.g. year:lt:2024; repeatable")
	pos := parseArgs(fs, args)

	idv, err := oneArg(*id, pos)
	if err != nil {
		return err
	}
	if len(filters)+len(where) > 0 {
		if idv != "" {
			return fmt.Errorf("give an id or filters, not both")
		}
		return deleteByFilter(addr, *tenant, filters, where, *jsonOut)
	}
	if idv == "" {
		return usageError("delete <id> [-tenant name], or delete -where key:op:value")
	}
	return withClient(addr, func(ctx context.Context, c pb.NuclaDBClient) error {
		resp, err := c.Delete(ctx, &pb.DeleteRequest{Id: idv, TenantId: *tenant})
		if err != nil {
			return err
		}
		if *jsonOut {
			return printJSON(map[string]any{"id": idv, "deleted": resp.GetDeleted()})
		}
		if resp.GetDeleted() {
			fmt.Printf("deleted id=%s\n", idv)
		} else {
			fmt.Printf("no vector with id=%s\n", idv)
		}
		return nil
	})
}

func deleteByFilter(addr, tenant string, filters, where kvFlags, jsonOut bool) error {
	pbFilters, err := cliFilters(filters, where)
	if err != nil {
		return err
	}
	return withClient(addr, func(ctx context.Context, c pb.NuclaDBClient) error {
		resp, err := c.DeleteByFilter(ctx, &pb.DeleteByFilterRequest{TenantId: tenant, Filters: pbFilters})
		if err != nil {
			return err
		}
		if jsonOut {
			return printJSON(map[string]any{"deleted": resp.GetDeleted()})
		}
		noun := "vectors"
		if resp.GetDeleted() == 1 {
			noun = "vector"
		}
		fmt.Printf("deleted %d %s\n", resp.GetDeleted(), noun)
		return nil
	})
}

// cliFilters turns -filter key=value and -where key:op:value flags into
// request filters. A vector must match every one, so none may be dropped:
// delete would then remove more than was asked for.
func cliFilters(filters, where kvFlags) ([]*pb.MetadataFilter, error) {
	var out []*pb.MetadataFilter
	for _, p := range filters {
		f, err := parseFilter(p)
		if err != nil {
			return nil, err
		}
		out = append(out, f)
	}
	for _, w := range where {
		f, err := parseWhere(w)
		if err != nil {
			return nil, err
		}
		out = append(out, f)
	}
	return out, nil
}

func runPing(addr string, args []string) error {
	fs := flag.NewFlagSet("ping", flag.ExitOnError)
	jsonOut := fs.Bool("json", false, "print machine-readable JSON instead of a human-friendly line")
	parseArgs(fs, args)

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
