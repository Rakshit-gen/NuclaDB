package bench

import (
	"fmt"
	"os"
	"os/exec"
	"sort"
	"strconv"
	"strings"
	"sync"
	"time"
)

// Backend is anything that can be bulk-loaded and searched — implemented
// once for NuclaDB and once for Qdrant, both over gRPC, so the exact same measurement code drives both and the
// resulting numbers are directly comparable.
type Backend interface {
	Name() string
	Upsert(vectors [][]float32) error
	Search(query []float32, topK, ef int) ([]uint64, error)
	// RSSBytes returns the backend process's current resident set size,
	// for the memory-footprint comparison.
	RSSBytes() (uint64, error)
}

// Point is one measurement at a given ef. QPS is the median over the
// run's passes, with the slowest and fastest pass alongside it; P50 and P95
// are per-query latencies pooled across every pass.
type Point struct {
	EF       int
	Recall   float64
	QPS      float64
	QPSMin   float64
	QPSMax   float64
	P50      time.Duration
	P95      time.Duration
	P99      time.Duration
	PassQPS  []float64
	RSSBytes uint64
	// FootprintBytes is macOS's physical footprint (0 elsewhere): memory
	// the process holds that the OS can't just drop, so unlike RSS it
	// leaves out clean file pages, such as vectors read back from disk.
	FootprintBytes uint64
}

// Report is a full run's results for one backend.
type Report struct {
	Backend       string
	NumVectors    int
	NumQueries    int
	Dim           int
	BuildDuration time.Duration
	BuildRSSBytes uint64
	// BuildFootprintBytes is FootprintBytes after the build.
	BuildFootprintBytes uint64
	Points              []Point
	// LoadBefore and LoadAfter are the host's 1, 5 and 15 minute load
	// averages around this backend's run. Client and server share the
	// machine, so a busy host shows up here before it shows up as a slow
	// engine.
	LoadBefore, LoadAfter string
}

// Run bulk-loads base into backend, then measures recall@topK and QPS at
// every ef in efValues by running every query in queries sequentially,
// iterations times over (one pass is noisy on a shared machine)
// (single connection — this is a latency/correctness benchmark, not a
// concurrency-throughput one; see docs/writeups for that distinction).
// groundtruth[i] must be query i's true nearest-neighbor ids, closest
// first, as loaded by LoadIvecs.
func Run(backend Backend, base, queries [][]float32, groundtruth [][]int32, efValues []int, topK, iterations int) (*Report, error) {
	iterations = max(iterations, 1)
	loadBefore := loadAvg()
	buildStart := time.Now()
	if err := backend.Upsert(base); err != nil {
		return nil, fmt.Errorf("bench: %s upsert: %w", backend.Name(), err)
	}
	buildDuration := time.Since(buildStart)
	buildRSS, err := backend.RSSBytes()
	if err != nil {
		return nil, fmt.Errorf("bench: %s RSS after build: %w", backend.Name(), err)
	}

	report := &Report{
		Backend:       backend.Name(),
		NumVectors:    len(base),
		NumQueries:    len(queries),
		Dim:           len(base[0]),
		BuildDuration: buildDuration,
		BuildRSSBytes: buildRSS,

		BuildFootprintBytes: footprintBytes(backend),
		LoadBefore:          loadBefore,
	}

	for _, ef := range efValues {
		var totalRecall float64
		qps := make([]float64, 0, iterations)
		latencies := make([]time.Duration, 0, iterations*len(queries))
		// One unmeasured pass first, so the first measured one doesn't pay
		// for cold caches.
		for _, q := range queries {
			if _, err := backend.Search(q, topK, ef); err != nil {
				return nil, fmt.Errorf("bench: %s warmup at ef=%d: %w", backend.Name(), ef, err)
			}
		}
		for pass := 0; pass < iterations; pass++ {
			start := time.Now()
			for i, q := range queries {
				t0 := time.Now()
				ids, err := backend.Search(q, topK, ef)
				if err != nil {
					return nil, fmt.Errorf("bench: %s search at ef=%d: %w", backend.Name(), ef, err)
				}
				latencies = append(latencies, time.Since(t0))
				if pass == 0 {
					totalRecall += recallAt(ids, groundtruth[i], topK)
				}
			}
			qps = append(qps, float64(len(queries))/time.Since(start).Seconds())
		}
		passQPS := append([]float64(nil), qps...)
		sort.Float64s(qps)
		sort.Slice(latencies, func(i, j int) bool { return latencies[i] < latencies[j] })

		rss, err := backend.RSSBytes()
		if err != nil {
			return nil, fmt.Errorf("bench: %s RSS at ef=%d: %w", backend.Name(), ef, err)
		}

		report.Points = append(report.Points, Point{
			EF:       ef,
			Recall:   totalRecall / float64(len(queries)),
			QPS:      qps[len(qps)/2],
			QPSMin:   qps[0],
			QPSMax:   qps[len(qps)-1],
			P50:      latencies[len(latencies)*50/100],
			P95:      latencies[len(latencies)*95/100],
			P99:      latencies[len(latencies)*99/100],
			PassQPS:  passQPS,
			RSSBytes: rss,

			FootprintBytes: footprintBytes(backend),
		})
	}
	report.LoadAfter = loadAvg()
	return report, nil
}

func recallAt(got []uint64, want []int32, topK int) float64 {
	if len(want) > topK {
		want = want[:topK]
	}
	wantSet := make(map[uint64]bool, len(want))
	for _, id := range want {
		if id >= 0 {
			wantSet[uint64(id)] = true
		}
	}
	hit := 0
	for _, id := range got {
		if wantSet[id] {
			hit++
		}
	}
	if len(want) == 0 {
		return 1
	}
	return float64(hit) / float64(len(want))
}

// footprintBytes returns the physical footprint, from macOS's footprint
// tool, of a backend that reports its process id, or 0 when there's no
// such tool or backend.
func footprintBytes(b Backend) uint64 {
	p, ok := b.(interface{ PID() int })
	if !ok {
		return 0
	}
	out, err := exec.Command("footprint", "-p", strconv.Itoa(p.PID())).Output()
	if err != nil {
		return 0
	}
	f := strings.Fields(string(out))
	for i, w := range f {
		if w != "Footprint:" || i+2 >= len(f) {
			continue
		}
		v, err := strconv.ParseFloat(f[i+1], 64)
		if err != nil {
			return 0
		}
		switch f[i+2] {
		case "KB":
			v *= 1 << 10
		case "MB":
			v *= 1 << 20
		case "GB":
			v *= 1 << 30
		}
		return uint64(v)
	}
	return 0
}

// loadAvg returns the 1, 5 and 15 minute load averages as "a b c", or ""
// if the host doesn't say.
func loadAvg() string {
	out, err := os.ReadFile("/proc/loadavg")
	if err != nil {
		if out, err = exec.Command("sysctl", "-n", "vm.loadavg").Output(); err != nil {
			return ""
		}
	}
	f := strings.Fields(strings.Trim(strings.TrimSpace(string(out)), "{}"))
	if len(f) < 3 {
		return ""
	}
	return strings.Join(f[:3], " ")
}

// rssBytesForPID shells out to `ps` for a process's current resident set
// size — portable across macOS and Linux, unlike /proc (macOS has none).
func rssBytesForPID(pid int) (uint64, error) {
	out, err := exec.Command("ps", "-o", "rss=", "-p", strconv.Itoa(pid)).Output()
	if err != nil {
		return 0, fmt.Errorf("ps -o rss= -p %d: %w", pid, err)
	}
	kb, err := strconv.ParseUint(strings.TrimSpace(string(out)), 10, 64)
	if err != nil {
		return 0, fmt.Errorf("parsing ps output %q: %w", out, err)
	}
	return kb * 1024, nil
}

// QPSCell formats the median QPS with the spread across passes, e.g. "5214 (4980-5390)".
func (p Point) QPSCell() string {
	return fmt.Sprintf("%.0f (%.0f-%.0f)", p.QPS, p.QPSMin, p.QPSMax)
}

// LatencyCell formats p50 / p95 latency in milliseconds.
func (p Point) LatencyCell() string {
	return fmt.Sprintf("%.2f / %.2f ms", float64(p.P50)/1e6, float64(p.P95)/1e6)
}

// Concurrent is a closed-loop throughput run: clients goroutines each send
// their next search when the previous one returns.
type Concurrent struct {
	Clients  int
	QPS      float64
	P50, P99 time.Duration
	Errors   int
	FirstErr error // first error seen, so a run with errors says why
}

// RunConcurrent searches queries round-robin from clients goroutines for d.
// backend.Search must be safe for concurrent use.
func RunConcurrent(backend Backend, queries [][]float32, topK, ef, clients int, d time.Duration) Concurrent {
	var mu sync.Mutex
	var lat []time.Duration
	errs := 0
	var first error
	deadline := time.Now().Add(d)
	var wg sync.WaitGroup
	for c := 0; c < clients; c++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			var mine []time.Duration
			bad := 0
			for i := c; time.Now().Before(deadline); i += clients {
				start := time.Now()
				if _, err := backend.Search(queries[i%len(queries)], topK, ef); err != nil {
					if bad == 0 {
						mu.Lock()
						if first == nil {
							first = err
						}
						mu.Unlock()
					}
					bad++
					continue
				}
				mine = append(mine, time.Since(start))
			}
			mu.Lock()
			lat, errs = append(lat, mine...), errs+bad
			mu.Unlock()
		}()
	}
	wg.Wait()
	sort.Slice(lat, func(i, j int) bool { return lat[i] < lat[j] })
	out := Concurrent{Clients: clients, QPS: float64(len(lat)) / d.Seconds(), Errors: errs, FirstErr: first}
	if len(lat) > 0 {
		out.P50, out.P99 = lat[len(lat)/2], lat[len(lat)*99/100]
	}
	return out
}
