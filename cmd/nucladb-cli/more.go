package main

import (
	"cmp"
	"context"
	"flag"
	"fmt"
	"maps"
	"os"
	"slices"
	"strconv"
	"strings"
	"text/tabwriter"

	"github.com/Rakshit-gen/nucladb/internal/engine"
	pb "github.com/Rakshit-gen/nucladb/proto/nucladbv1"
)

// withClient dials addr and runs fn with a timeout, closing the connection
// afterwards.
func withClient(addr string, fn func(context.Context, pb.NuclaDBClient) error) error {
	conn, err := dial(addr)
	if err != nil {
		return err
	}
	defer func() { _ = conn.Close() }()
	ctx, cancel := ctxWithTimeout()
	defer cancel()
	return fn(ctx, pb.NewNuclaDBClient(conn))
}

// parseMetric maps "cosine", "l2" or "dot" to the enum; "" means the
// server's default.
func parseMetric(s string) (pb.DistanceMetric, error) {
	if s == "" {
		return pb.DistanceMetric_DISTANCE_METRIC_UNSPECIFIED, nil
	}
	if v, ok := pb.DistanceMetric_value["DISTANCE_METRIC_"+strings.ToUpper(s)]; ok {
		return pb.DistanceMetric(v), nil
	}
	return 0, fmt.Errorf("unknown metric %q (want cosine, l2 or dot)", s)
}

func metricName(m pb.DistanceMetric) string {
	return strings.ToLower(strings.TrimPrefix(m.String(), "DISTANCE_METRIC_"))
}

// parseWhere reads a -where clause: key:op or key:op:value, where value
// is comma-separated for in and not_in. Examples: year:gte:2024,
// team:in:search,ads, color:exists.
func parseWhere(s string) (*pb.MetadataFilter, error) {
	parts := strings.SplitN(s, ":", 3)
	if len(parts) < 2 {
		return nil, fmt.Errorf("-where %q: want key:op or key:op:value", s)
	}
	op, ok := pb.FilterOp_value["FILTER_OP_"+strings.ToUpper(parts[1])]
	if !ok {
		return nil, fmt.Errorf("-where %q: unknown op %q (want eq, ne, in, not_in, gt, gte, lt, lte, exists)", s, parts[1])
	}
	f := &pb.MetadataFilter{Key: parts[0], Op: pb.FilterOp(op)}
	if len(parts) == 3 {
		if f.Op == pb.FilterOp_FILTER_OP_IN || f.Op == pb.FilterOp_FILTER_OP_NOT_IN {
			f.Values = strings.Split(parts[2], ",")
		} else {
			f.Value = parts[2]
		}
	}
	return f, nil
}

func runGet(addr string, args []string) error {
	fs := flag.NewFlagSet("get", flag.ExitOnError)
	id := fs.String("id", "", "vector id (or the first argument)")
	tenant := fs.String("tenant", "", "tenant (default: \"default\")")
	jsonOut := fs.Bool("json", false, "print machine-readable JSON")
	pos := parseArgs(fs, args)
	idv := orArg(*id, pos)
	if idv == "" {
		return usageError("get <id> [<id> ...] [-tenant name]")
	}
	if *id == "" && len(pos) > 1 {
		return getMany(addr, pos, *tenant, *jsonOut)
	}
	return withClient(addr, func(ctx context.Context, c pb.NuclaDBClient) error {
		resp, err := c.Get(ctx, &pb.GetRequest{Id: idv, TenantId: *tenant})
		if err != nil {
			return err
		}
		v := resp.GetVector()
		if *jsonOut {
			return printJSON(vectorJSON(v))
		}
		printVector(v)
		return nil
	})
}

// vectorJSON is v for -json output, with text, sparse and named vectors
// only when set.
func vectorJSON(v *pb.Vector) map[string]any {
	out := map[string]any{"id": v.GetId(), "values": v.GetValues(), "metadata": engine.Metadata(v.GetMetadata())}
	if v.GetText() != "" {
		out["text"] = v.GetText()
	}
	if sv := v.GetSparse(); sv != nil {
		out["sparse"] = map[string]any{"indices": sv.GetIndices(), "values": sv.GetValues()}
	}
	if len(v.GetNamedVectors()) > 0 {
		named := map[string][]float32{}
		for name, nv := range v.GetNamedVectors() {
			named[name] = nv.GetValues()
		}
		out["named_vectors"] = named
	}
	return out
}

func printVector(v *pb.Vector) {
	fmt.Printf("id:       %s\nvector:   %v\nmetadata: %s\n", v.GetId(), v.GetValues(), metaString(v.GetMetadata()))
	if v.GetText() != "" {
		fmt.Printf("text:     %s\n", v.GetText())
	}
	if sv := v.GetSparse(); sv != nil {
		fmt.Printf("sparse:   %v %v\n", sv.GetIndices(), sv.GetValues())
	}
	names := slices.Sorted(maps.Keys(v.GetNamedVectors()))
	for _, name := range names {
		fmt.Printf("%-9s %v\n", name+":", v.GetNamedVectors()[name].GetValues())
	}
}

// getMany fetches several ids in one GetBatch call.
func getMany(addr string, ids []string, tenant string, jsonOut bool) error {
	return withClient(addr, func(ctx context.Context, c pb.NuclaDBClient) error {
		resp, err := c.GetBatch(ctx, &pb.GetBatchRequest{Ids: ids, TenantId: tenant})
		if err != nil {
			return err
		}
		if jsonOut {
			vecs := make([]map[string]any, 0, len(resp.GetVectors()))
			for _, v := range resp.GetVectors() {
				vecs = append(vecs, vectorJSON(v))
			}
			return printJSON(map[string]any{"vectors": vecs, "missing": append([]string{}, resp.GetMissing()...)})
		}
		for i, v := range resp.GetVectors() {
			if i > 0 {
				fmt.Println()
			}
			printVector(v)
		}
		if len(resp.GetMissing()) > 0 {
			fmt.Printf("\nnot found: %s\n", strings.Join(resp.GetMissing(), ", "))
		}
		return nil
	})
}

func runUpdateMetadata(addr string, args []string) error {
	fs := flag.NewFlagSet("update-metadata", flag.ExitOnError)
	id := fs.String("id", "", "vector id (or the first argument)")
	tenant := fs.String("tenant", "", "tenant (default: \"default\")")
	var meta kvFlags
	fs.Var(&meta, "meta", "metadata key=value pair; repeatable (or key=value arguments). Replaces all existing metadata")
	pos := parseArgs(fs, args)
	idv := orArg(*id, pos)
	if *id == "" && len(pos) > 0 {
		pos = pos[1:]
	}
	if idv == "" {
		return usageError("update-metadata <id> [key=value ...] [-tenant name]")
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
		if _, err := c.UpdateMetadata(ctx, &pb.UpdateMetadataRequest{Id: idv, Metadata: md, TenantId: *tenant}); err != nil {
			return err
		}
		fmt.Printf("updated id=%s\n", idv)
		return nil
	})
}

func runList(addr string, args []string) error {
	fs := flag.NewFlagSet("list", flag.ExitOnError)
	tenant := fs.String("tenant", "", "tenant id (default: the reserved \"default\" tenant)")
	pageSize := fs.Int("page-size", 0, "ids fetched per request (0 = server default)")
	var filters, where kvFlags
	fs.Var(&filters, "filter", "only ids whose metadata has key=value; repeatable")
	fs.Var(&where, "where", "only ids matching key:op[:value], e.g. year:gte:2024; repeatable")
	parseArgs(fs, args)
	pbFilters, err := cliFilters(filters, where)
	if err != nil {
		return err
	}
	return withClient(addr, func(ctx context.Context, c pb.NuclaDBClient) error {
		token := ""
		for {
			resp, err := c.List(ctx, &pb.ListRequest{TenantId: *tenant, PageToken: token, PageSize: int32(*pageSize), Filters: pbFilters})
			if err != nil {
				return err
			}
			for _, id := range resp.GetIds() {
				fmt.Println(id)
			}
			if token = resp.GetNextPageToken(); token == "" {
				return nil
			}
		}
	})
}

func runCount(addr string, args []string) error {
	fs := flag.NewFlagSet("count", flag.ExitOnError)
	tenant := fs.String("tenant", "", "tenant id (default: the reserved \"default\" tenant)")
	parseArgs(fs, args)
	return withClient(addr, func(ctx context.Context, c pb.NuclaDBClient) error {
		resp, err := c.Count(ctx, &pb.CountRequest{TenantId: *tenant})
		if err != nil {
			return err
		}
		fmt.Println(resp.GetCount())
		return nil
	})
}

func runTenants(addr string, args []string) error {
	fs := flag.NewFlagSet("tenants", flag.ExitOnError)
	jsonOut := fs.Bool("json", false, "print machine-readable JSON")
	parseArgs(fs, args)
	return withClient(addr, func(ctx context.Context, c pb.NuclaDBClient) error {
		resp, err := c.ListTenants(ctx, &pb.ListTenantsRequest{})
		if err != nil {
			return err
		}
		if *jsonOut {
			return printJSON(resp.GetTenants())
		}
		tw := tabwriter.NewWriter(os.Stdout, 0, 0, 2, ' ', 0)
		fmt.Fprintln(tw, "TENANT\tVECTORS\tDIM\tMETRIC\tINDEX\tFSYNC\tMAX VECTORS\tMAX QPS")
		limit := func(v float64) string {
			if v == 0 {
				return "-"
			}
			return strconv.FormatFloat(v, 'f', -1, 64)
		}
		for _, t := range resp.GetTenants() {
			fmt.Fprintf(tw, "%s\t%d\t%d\t%s\t%s\t%s\t%s\t%s\n",
				t.GetTenantId(), t.GetVectorCount(), t.GetDim(), metricName(t.GetMetric()), t.GetIndex(), cmp.Or(t.GetFsync(), "always"),
				limit(float64(t.GetQuota().GetMaxVectors())), limit(t.GetQuota().GetMaxQps()))
		}
		return tw.Flush()
	})
}

func runDeleteTenant(addr string, args []string) error {
	fs := flag.NewFlagSet("delete-tenant", flag.ExitOnError)
	id := fs.String("id", "", "tenant name (or the first argument)")
	name, err := oneArg(*id, parseArgs(fs, args))
	if err != nil {
		return err
	}
	if name == "" {
		return usageError("delete-tenant <name>")
	}
	return withClient(addr, func(ctx context.Context, c pb.NuclaDBClient) error {
		if _, err := c.DeleteTenant(ctx, &pb.DeleteTenantRequest{TenantId: name}); err != nil {
			return err
		}
		fmt.Printf("deleted tenant %q\n", name)
		return nil
	})
}

func runSetQuota(addr string, args []string) error {
	fs := flag.NewFlagSet("set-quota", flag.ExitOnError)
	id := fs.String("id", "", "tenant name (or the first argument)")
	maxVectors := fs.Int64("max-vectors", 0, "max vectors this tenant may hold (0 = unlimited)")
	maxQPS := fs.Float64("max-qps", 0, "max requests/sec for this tenant (0 = unlimited)")
	name, err := oneArg(*id, parseArgs(fs, args))
	if err != nil {
		return err
	}
	if name == "" {
		return usageError("set-quota <name> [-max-vectors N] [-max-qps N]")
	}
	return withClient(addr, func(ctx context.Context, c pb.NuclaDBClient) error {
		if _, err := c.SetQuota(ctx, &pb.SetQuotaRequest{TenantId: name, Quota: &pb.TenantQuota{MaxVectors: *maxVectors, MaxQps: *maxQPS}}); err != nil {
			return err
		}
		fmt.Printf("set quota for %q\n", name)
		return nil
	})
}
