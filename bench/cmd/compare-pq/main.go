// Command compare-pq runs the bench harness against two nucladbd servers on
// the same dataset, one with the default HNSW index and one started with
// -index=pq, and writes both to results-pq.md.
//
// Requires: a built nucladbd binary and a SIFT dataset. See
// bench/download.sh and bench/README.md.
package main

import (
	"flag"
	"fmt"
	"log"
	"os"

	"github.com/Rakshit-gen/nucladb/bench"
)

func main() {
	var (
		nucladbdBin = flag.String("nucladbd", "../bin/nucladbd", "path to the nucladbd binary (default assumes running from bench/)")
		dataDir     = flag.String("data", "./data/siftsmall", "path to an extracted SIFT dataset (./data/siftsmall or ./data/sift)")
		topK        = flag.Int("top-k", 10, "k for recall@k")
		iterations  = flag.Int("iterations", 5, "measured passes over the query set per ef; QPS is the median pass")
		out         = flag.String("out", "results-pq.md", "markdown report path")
	)
	flag.Parse()

	base, queries, groundtruth, err := bench.LoadSIFT(*dataDir)
	must(err)
	dim := len(base[0])
	log.Printf("compare-pq: loaded %d base vectors, %d queries, dim=%d", len(base), len(queries), dim)

	efValues := []int{10, 20, 50, 100, 200}
	var reports []*bench.Report
	for i, index := range []string{"hnsw", "pq"} {
		dir, err := os.MkdirTemp("", "nucladb-bench-"+index+"-*")
		must(err)
		defer os.RemoveAll(dir)

		log.Printf("compare-pq: benchmarking -index=%s...", index)
		backend, err := bench.StartNuclaDB(*nucladbdBin, dir, dim, "l2", fmt.Sprintf("127.0.0.1:%d", 19260+i), "-index", index)
		must(err)
		r, err := bench.Run(backend, base, queries, groundtruth, efValues, *topK, *iterations)
		must(err)
		must(backend.Close())
		r.Backend = "NuclaDB " + index
		reports = append(reports, r)
	}
	must(writeMarkdown(*out, reports, *topK))
}

func writeMarkdown(path string, reports []*bench.Report, topK int) error {
	f, err := os.Create(path)
	if err != nil {
		return err
	}
	defer f.Close()
	h, p := reports[0], reports[1]
	fmt.Fprintf(f, "# NuclaDB -index=hnsw vs -index=pq\n\n")
	fmt.Fprintf(f, "%d base vectors, %d queries, dim=%d. Single connection, sequential queries.\n\n", h.NumVectors, h.NumQueries, h.Dim)
	fmt.Fprintf(f, "| Index | Build time | RSS after build |\n|---|---|---|\n")
	for _, r := range reports {
		fmt.Fprintf(f, "| %s | %s | %.1f MB |\n", r.Backend, r.BuildDuration, float64(r.BuildRSSBytes)/1e6)
	}
	fmt.Fprintf(f, "\n| ef | hnsw recall@%d | pq recall@%d | hnsw QPS | pq QPS | hnsw p50 / p95 | pq p50 / p95 |\n|---|---|---|---|---|---|---|\n", topK, topK)
	for i := range h.Points {
		a, b := h.Points[i], p.Points[i]
		fmt.Fprintf(f, "| %d | %.3f | %.3f | %s | %s | %s | %s |\n", a.EF, a.Recall, b.Recall, a.QPSCell(), b.QPSCell(), a.LatencyCell(), b.LatencyCell())
	}
	log.Printf("compare-pq: wrote %s", path)
	return nil
}

func must(err error) {
	if err != nil {
		log.Fatal(err)
	}
}
