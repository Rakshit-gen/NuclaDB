// Command compare-cluster re-runs the bench harness against a real
// multi-node NuclaDB cluster (numShards independent nucladbd processes
// behind the real scatter-gather router) and compares it to the same
// single-node run from bench/cmd/compare, on the same dataset. Nothing
// here is estimated — every number is measured by actually running both
// topologies on this machine.
//
// Requires: a built nucladbd binary and the siftsmall dataset. See
// bench/download.sh and bench/README.md.
package main

import (
	"flag"
	"fmt"
	"log"
	"os"
	"strconv"
	"strings"
	"time"

	"github.com/Rakshit-gen/nucladb/bench"
)

func main() {
	var (
		nucladbdBin = flag.String("nucladbd", "../bin/nucladbd", "path to the nucladbd binary (default assumes running from bench/)")
		dataDir     = flag.String("data", "./data/siftsmall", "path to an extracted SIFT dataset (./data/siftsmall or ./data/sift)")
		topK        = flag.Int("top-k", 10, "k for recall@k")
		iterations  = flag.Int("iterations", 5, "measured passes over the query set per ef; QPS is the median pass")
		numNodes    = flag.Int("nodes", 3, "cluster nodes")
		numShards   = flag.Int("shards", 4, "shards each tenant is split into")
		rf          = flag.Int("replication-factor", 2, "copies of each shard")
		writeAck    = flag.String("write-ack", "replica", "replica or leader")
		basePort    = flag.Int("base-port", 19300, "first port; node i uses base+i (raft), base+100+i (gRPC), base+200+i (replication)")
		out         = flag.String("out", "results-cluster.md", "markdown report path")
		clientsCSV  = flag.String("clients", "", "after the sequential passes, run closed-loop cluster searches at these client counts (e.g. 1,8,32)")
		clientsEf   = flag.Int("clients-ef", 50, "ef for the -clients runs")
		clientsFor  = flag.Duration("clients-duration", 5*time.Second, "measured time per -clients run")
	)
	flag.Parse()

	base, queries, groundtruth, err := bench.LoadSIFT(*dataDir)
	must(err)
	dim := len(base[0])
	log.Printf("compare-cluster: loaded %d base vectors, %d queries, dim=%d", len(base), len(queries), dim)

	efValues := []int{10, 20, 50, 100, 200}

	singleDataDir, err := os.MkdirTemp("", "nucladb-bench-single-*")
	must(err)
	defer os.RemoveAll(singleDataDir)

	log.Println("compare-cluster: starting single-node nucladbd...")
	singleBackend, err := bench.StartNuclaDB(*nucladbdBin, singleDataDir, dim, "l2", "127.0.0.1:19250")
	must(err)

	log.Println("compare-cluster: benchmarking single-node NuclaDB...")
	singleReport, err := bench.Run(singleBackend, base, queries, groundtruth, efValues, *topK, *iterations)
	must(err)
	must(singleBackend.Close())

	clusterDataDir, err := os.MkdirTemp("", "nucladb-bench-cluster-*")
	must(err)
	defer os.RemoveAll(clusterDataDir)

	log.Printf("compare-cluster: starting a %d-node nucladbd cluster...", *numNodes)
	clusterBackend, err := bench.StartNuclaDBCluster(*nucladbdBin, clusterDataDir, dim, "l2", *numNodes, *numShards, *rf, *basePort, *writeAck)
	must(err)
	// log.Fatal skips defers, so stop the nodes before failing.
	mustCluster := func(err error) {
		if err != nil {
			_ = clusterBackend.Close()
			log.Fatal(err)
		}
	}

	log.Println("compare-cluster: benchmarking NuclaDB cluster...")
	clusterReport, err := bench.Run(clusterBackend, base, queries, groundtruth, efValues, *topK, *iterations)
	mustCluster(err)
	for _, f := range strings.Split(*clientsCSV, ",") {
		if f = strings.TrimSpace(f); f == "" {
			continue
		}
		n, err := strconv.Atoi(f)
		mustCluster(err)
		r := bench.RunConcurrent(clusterBackend, queries, *topK, *clientsEf, n, *clientsFor)
		fmt.Printf("cluster concurrent ef=%d clients=%d: %.0f QPS, p50 %s, p99 %s, errors %d\n",
			*clientsEf, r.Clients, r.QPS, r.P50.Round(time.Microsecond), r.P99.Round(time.Microsecond), r.Errors)
		if r.FirstErr != nil {
			fmt.Printf("  first error: %v\n", r.FirstErr)
		}
	}
	must(clusterBackend.Close())

	printReport(singleReport, *topK)
	printReport(clusterReport, *topK)
	printComparison(singleReport, clusterReport, *topK)
	must(writeMarkdown(*out, singleReport, clusterReport, *numNodes, *numShards, *rf, *topK))
}

func printReport(r *bench.Report, topK int) {
	fmt.Printf("\n=== %s ===\n", r.Backend)
	fmt.Printf("build: %d vectors, dim=%d, %s, RSS after build: %.1f MB\n",
		r.NumVectors, r.Dim, r.BuildDuration, float64(r.BuildRSSBytes)/1e6)
	fmt.Printf("%-6s %-12s %-24s %-22s %-10s\n", "ef", fmt.Sprintf("recall@%d", topK), "QPS median (min-max)", "p50 / p95", "RSS (MB)")
	for _, p := range r.Points {
		fmt.Printf("%-6d %-12.4f %-24s %-22s %-10.1f\n", p.EF, p.Recall, p.QPSCell(), p.LatencyCell(), float64(p.RSSBytes)/1e6)
	}
}

func printComparison(a, b *bench.Report, topK int) {
	fmt.Printf("\n=== %s vs %s (recall@%d) ===\n", a.Backend, b.Backend, topK)
	fmt.Printf("%-6s %-12s %-12s %-12s %-12s\n", "ef", a.Backend+" recall", b.Backend+" recall", a.Backend+" QPS", b.Backend+" QPS")
	for i := range a.Points {
		pa, pb := a.Points[i], b.Points[i]
		fmt.Printf("%-6d %-12.4f %-12.4f %-12.0f %-12.0f\n", pa.EF, pa.Recall, pb.Recall, pa.QPS, pb.QPS)
	}
}

func writeMarkdown(path string, single, cluster *bench.Report, numNodes, numShards, rf, topK int) error {
	f, err := os.Create(path)
	if err != nil {
		return fmt.Errorf("creating %s: %w", path, err)
	}
	defer f.Close()

	w := func(format string, args ...any) {
		if err != nil {
			return
		}
		_, err = fmt.Fprintf(f, format, args...)
	}

	w("# One nucladbd vs a %d-node cluster\n\n", numNodes)
	w("%d base vectors, %d queries, dim=%d. Single connection, sequential queries, all processes on one machine.\n\n",
		single.NumVectors, single.NumQueries, single.Dim)

	w("| Setup | Build time | RSS after build, all processes |\n|---|---|---|\n")
	w("| %s | %s | %.1f MB |\n", single.Backend, single.BuildDuration.Round(time.Millisecond), float64(single.BuildRSSBytes)/1e6)
	w("| %s | %s | %.1f MB |\n\n", cluster.Backend, cluster.BuildDuration.Round(time.Millisecond), float64(cluster.BuildRSSBytes)/1e6)

	w("| ef | one node recall@%d | cluster recall@%d | one node QPS | cluster QPS | one node p50 / p95 | cluster p50 / p95 |\n", topK, topK)
	w("|---|---|---|---|---|---|---|\n")
	for i := range single.Points {
		ps, pc := single.Points[i], cluster.Points[i]
		w("| %d | %.3f | %.3f | %s | %s | %s | %s |\n",
			ps.EF, ps.Recall, pc.Recall, ps.QPSCell(), pc.QPSCell(), ps.LatencyCell(), pc.LatencyCell())
	}

	w("\n- The cluster is %d nucladbd processes in cluster mode, each tenant split into %d shards with %d copies of each. ", numNodes, numShards, rf)
	w("Writes go in as batches of 500 through one node, which sends each shard leader its part; ")
	w("with replica acks a batch returns once a replica has it on disk too.\n")
	w("- Searches take turns across the nodes. Each search asks every shard's leader and merges their top %d.\n", topK)
	w("- RSS is summed over all processes. With %d copies of every shard the cluster holds the data %d times.\n", rf, rf)
	w("- Everything ran on one machine, so the cluster's extra hops are loopback calls, and its nodes share the same cores.\n")

	if err != nil {
		return fmt.Errorf("writing %s: %w", path, err)
	}
	log.Printf("compare-cluster: wrote %s", path)
	return nil
}

func must(err error) {
	if err != nil {
		log.Fatal(err)
	}
}
