// Command compare runs the real head-to-head benchmark: build NuclaDB and
// Qdrant against the same dataset over their own network APIs, sweep the
// same ef values, and print recall/QPS/memory side by side. Nothing here
// is estimated — every number is measured by actually running both
// systems on this machine.
//
// Requires: a built nucladbd binary, a downloaded qdrant binary, and the
// SIFT dataset (siftsmall or SIFT-1M). See bench/download.sh and bench/README.md.
package main

import (
	"encoding/json"
	"flag"
	"fmt"
	"io"
	"log"
	"os"
	"path/filepath"
	"runtime"
	"strconv"
	"time"

	"github.com/Rakshit-gen/nucladb/bench"
)

func main() {
	var (
		nucladbdBin = flag.String("nucladbd", "../bin/nucladbd", "path to the nucladbd binary (default assumes running from bench/)")
		qdrantBin   = flag.String("qdrant", "./.qdrant-bin/qdrant", "path to the qdrant binary")
		dataDir     = flag.String("data", "./data/siftsmall", "path to an extracted SIFT dataset (./data/siftsmall or ./data/sift)")
		topK        = flag.Int("top-k", 10, "k for recall@k")
		iterations  = flag.Int("iterations", 5, "measured passes over the query set per ef; QPS is the median pass")
		m           = flag.Int("m", 16, "HNSW M (bidirectional links per node)")
		efConstruct = flag.Int("ef-construct", 200, "HNSW build-time candidate list size")
		raw         = flag.String("raw", "", "optional JSON run report with pass-level results")
		out         = flag.String("out", "results.md", "markdown report to write")
		index       = flag.String("index", "hnsw", "nucladbd -index: hnsw or sq8")
		qdrantSQ    = flag.Bool("qdrant-sq", false, "turn on Qdrant's int8 scalar quantization, original vectors on disk")
		threads     = flag.Int("threads", 0, "cap both engines' build threads (nucladbd GOMAXPROCS, Qdrant max_indexing_threads); 0 = all cores")
	)
	flag.Parse()
	if *threads > 0 {
		os.Setenv("GOMAXPROCS", strconv.Itoa(*threads)) // inherited by the nucladbd subprocess
	}

	base, queries, groundtruth, err := bench.LoadSIFT(*dataDir)
	must(err)
	dim := len(base[0])
	log.Printf("compare: loaded %d base vectors, %d queries, dim=%d", len(base), len(queries), dim)

	efValues := []int{10, 20, 50, 100, 200}

	nucladbDataDir, err := os.MkdirTemp("", "nucladb-bench-*")
	must(err)
	defer os.RemoveAll(nucladbDataDir)

	log.Println("compare: starting nucladbd...")
	// No periodic snapshot during the run: at 1M vectors one lands a few
	// minutes in, mid-sweep, and the passes after it ran up to 2x slower for
	// about 45 s. Qdrant gets no comparable background work here either; its
	// indexing is finished before measuring starts.
	nuclaBackend, err := bench.StartNuclaDB(*nucladbdBin, nucladbDataDir, dim, "l2", "127.0.0.1:19200",
		"-index", *index, "-snapshot-interval", "24h")
	must(err)
	if *index != "hnsw" {
		nuclaBackend.Label = "NuclaDB " + *index
	}
	onFatal = func() { _ = nuclaBackend.Close() }

	log.Println("compare: benchmarking NuclaDB...")
	nuclaReport, err := bench.Run(nuclaBackend, base, queries, groundtruth, efValues, *topK, *iterations)
	must(err)
	must(nuclaBackend.Close())

	qdrantStorageDir, err := os.MkdirTemp("", "qdrant-bench-*")
	must(err)
	defer os.RemoveAll(qdrantStorageDir)

	log.Println("compare: starting qdrant...")
	qdrantBackend, err := bench.StartQdrant(*qdrantBin, qdrantStorageDir, dim, "Euclid", 19201, 19202, *m, *efConstruct, *threads, *qdrantSQ)
	must(err)
	onFatal = func() { _ = qdrantBackend.Close() }

	log.Println("compare: benchmarking Qdrant...")
	qdrantReport, err := bench.Run(qdrantBackend, base, queries, groundtruth, efValues, *topK, *iterations)
	must(err)
	must(qdrantBackend.Close())

	printReport(nuclaReport, *topK)
	printReport(qdrantReport, *topK)
	printComparison(nuclaReport, qdrantReport, *topK)
	must(writeMarkdown(*out, filepath.Base(*dataDir), nuclaReport, qdrantReport, *topK))
	if *raw != "" {
		data, err := json.MarshalIndent(struct {
			Arguments []string
			Platform  string
			GoVersion string
			Timestamp time.Time
			Reports   []*bench.Report
		}{os.Args[1:], runtime.GOOS + "/" + runtime.GOARCH, runtime.Version(), time.Now().UTC(), []*bench.Report{nuclaReport, qdrantReport}}, "", "  ")
		must(err)
		must(os.WriteFile(*raw, append(data, '\n'), 0o644))
	}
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

// errWriter accumulates the first write error across many sequential
// Fprintf calls, so each call site doesn't need its own error check —
// checked once at the end instead of fifteen times inline.
type errWriter struct {
	w   io.Writer
	err error
}

func (ew *errWriter) printf(format string, args ...any) {
	if ew.err != nil {
		return
	}
	_, ew.err = fmt.Fprintf(ew.w, format, args...)
}

func writeMarkdown(path, dataset string, a, b *bench.Report, topK int) error {
	f, err := os.Create(path)
	if err != nil {
		return fmt.Errorf("creating %s: %w", path, err)
	}
	defer f.Close()

	ew := &errWriter{w: f}
	ew.printf("# NuclaDB vs Qdrant: %s benchmark\n\n", dataset)
	ew.printf("Real measurements from running both systems over gRPC ")
	ew.printf("on the same machine, same dataset, same recall@%d target — not estimates.\n\n", topK)
	ew.printf("%d base vectors, %d queries, dim=%d.\n\n", a.NumVectors, a.NumQueries, a.Dim)

	ew.printf("## Build\n\n")
	ew.printf("| Backend | Build time | RSS after build | Footprint after build |\n|---|---|---|---|\n")
	ew.printf("| %s | %s | %.1f MB | %s |\n", a.Backend, a.BuildDuration, float64(a.BuildRSSBytes)/1e6, mb(a.BuildFootprintBytes))
	ew.printf("| %s | %s | %.1f MB | %s |\n\n", b.Backend, b.BuildDuration, float64(b.BuildRSSBytes)/1e6, mb(b.BuildFootprintBytes))
	ew.printf("Host load average (1, 5, 15 min) before and after each run: %s %s to %s; %s %s to %s.\n\n",
		a.Backend, a.LoadBefore, a.LoadAfter, b.Backend, b.LoadBefore, b.LoadAfter)

	ew.printf("## Recall / QPS / memory vs ef\n\n")
	ew.printf("| ef | %s recall@%d | %s recall@%d | %s QPS | %s QPS | %s p50 / p95 | %s p50 / p95 | %s RSS | %s RSS | %s footprint | %s footprint |\n",
		a.Backend, topK, b.Backend, topK, a.Backend, b.Backend, a.Backend, b.Backend, a.Backend, b.Backend, a.Backend, b.Backend)
	ew.printf("|---|---|---|---|---|---|---|---|---|---|---|\n")
	for i := range a.Points {
		pa, pb := a.Points[i], b.Points[i]
		ew.printf("| %d | %.4f | %.4f | %s | %s | %s | %s | %.1f MB | %.1f MB | %s | %s |\n",
			pa.EF, pa.Recall, pb.Recall, pa.QPSCell(), pb.QPSCell(), pa.LatencyCell(), pb.LatencyCell(), float64(pa.RSSBytes)/1e6, float64(pb.RSSBytes)/1e6, mb(pa.FootprintBytes), mb(pb.FootprintBytes))
	}

	ew.printf("\n## Notes\n\n")
	ew.printf("- **RSS and footprint.** RSS counts every page the process has in memory, including clean file pages the OS can drop at any time. ")
	ew.printf("Footprint (macOS's `footprint` tool, the number Activity Monitor shows) leaves those out. ")
	ew.printf("They differ most for NuclaDB's sq8 index, whose full vectors live in a file and are read back only to rescore the best few candidates.\n")
	ew.printf("- **Qdrant's `full_scan_threshold` is set explicitly to 10 (its API-enforced minimum) here.** ")
	ew.printf("Its default (10,000 KB) is comfortably above this dataset's raw size (~%.0f KB), which means ", float64(a.NumVectors*a.Dim*4)/1000)
	ew.printf("an out-of-the-box comparison at this scale would silently have been exact-search-vs-HNSW, not HNSW-vs-HNSW. ")
	ew.printf("Discovered by noticing suspiciously perfect 1.0 recall at every ef on the first run; see the writeup.\n")
	ew.printf("- **Qdrant's `indexing_threshold` is set to 1 KB, and its build time runs until every vector is indexed.** ")
	ew.printf("Its default (10,000 KB) is also above this dataset's size, so Qdrant never built an HNSW index in earlier runs: ")
	ew.printf("its build time was point ingest only (~120ms) and every search was brute force, which is why its recall was 1.0 at every ef. ")
	ew.printf("Upserts with wait=true return before indexing, so the harness polls until `indexed_vectors_count` covers every vector.\n")
	ew.printf("- **%s builds through BatchUpsert in batches of 500.** Each batch shares one WAL fsync, and the graph searches for ", a.Backend)
	ew.printf("the batch's neighbors on every core before linking them in order (`hnsw.Graph.InsertBatch`).\n")
	ew.printf("- **Qdrant is held to one segment** (`default_segment_number: 1`), so both engines search one HNSW graph per query. ")
	ew.printf("Its default on this machine is 5 segments, each searched at the requested ef and then merged, which made its ef=10 ")
	ew.printf("about five times the search work of NuclaDB's.\n")
	ew.printf("- **Both engines are driven over gRPC.** Qdrant's upserts and searches use its official Go client ")
	ew.printf("(`github.com/qdrant/go-client`); only collection setup and the index-progress poll use its REST API.\n")
	if a.NumVectors < 100_000 {
		ew.printf("- At only %d vectors, recall for both engines converges close to 1.0 by moderate ef. ", a.NumVectors)
		ew.printf("See `results-sift1m.md` for the 1M-vector run.\n")
	}

	if ew.err != nil {
		return fmt.Errorf("writing %s: %w", path, ew.err)
	}
	log.Printf("compare: wrote %s", path)
	return nil
}

// onFatal stops the running server subprocess, which log.Fatal would
// otherwise leave behind holding its port.
var onFatal = func() {}

func must(err error) {
	if err != nil {
		onFatal()
		log.Fatal(err)
	}
}

// mb formats a byte count, or n/a for an unmeasured 0.
func mb(n uint64) string {
	if n == 0 {
		return "n/a"
	}
	return fmt.Sprintf("%.1f MB", float64(n)/1e6)
}
