// Command workload drives a NuclaDB cluster for the multi-machine test
// (see ../README.md): it loads vectors, measures search latency and
// recall, writes under faults while recording every confirmed write, and
// checks that each server can read every confirmed write back.
//
//	workload load   -addrs a:9090,b:9090,c:9090 -n 20000
//	workload search -addrs ... -n 20000
//	workload write  -addrs ... -duration 60s -out acked.txt
//	workload verify -addrs ... -acked acked.txt
//
// It connects over TLS trusting -ca, with the API key in NUCLADB_API_KEY.
package main

import (
	"bufio"
	"context"
	"crypto/tls"
	"crypto/x509"
	"errors"
	"flag"
	"fmt"
	"log"
	"math/rand/v2"
	"os"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/Rakshit-gen/nucladb/client"
	"github.com/Rakshit-gen/nucladb/internal/cluster/router"
	"github.com/Rakshit-gen/nucladb/internal/engine"
)

var (
	addrs  = flag.String("addrs", "", "comma-separated gRPC addresses of every server")
	ca     = flag.String("ca", "certs/ca.pem", "cluster CA certificate")
	n      = flag.Int("n", 20000, "vectors to load, and the set search measures recall against")
	dim    = flag.Int("dim", 128, "vector size")
	shards = flag.Int("shards", 8, "the cluster's shard count, to say which shard a missing write was on")
	filter = flag.Bool("filter", true, "search with a filter on the loaded set's bucket key; without it, recall only holds before any writes")
)

func main() {
	if len(os.Args) < 2 {
		log.Fatal("usage: workload load|search|write|verify|issue-restore-key [flags]")
	}
	cmd := os.Args[1]
	fs := flag.CommandLine
	duration := fs.Duration("duration", 60*time.Second, "write: how long to write")
	conc := fs.Int("concurrency", 8, "write and search: concurrent clients")
	out := fs.String("out", "acked.txt", "write: file of confirmed ids")
	prefix := fs.String("prefix", "w", "write: id prefix; give each run its own so runs don't overwrite each other")
	acked := fs.String("acked", "acked.txt", "verify: file of confirmed ids")
	readProbes := fs.Bool("read-probes", false, "write: check confirmed IDs concurrently through every endpoint")
	queries := fs.Int("queries", 500, "search: queries to run")
	includeSeed := fs.Bool("include-seed", false, "verify: read every seeded ID as well as acknowledged writes")
	minCount := fs.Int64("min-count", 0, "verify: fail if a server counts fewer vectors")
	if err := fs.Parse(os.Args[2:]); err != nil {
		log.Fatal(err)
	}
	clients := connect()
	ctx := context.Background()
	switch cmd {
	case "load":
		load(ctx, clients[0])
	case "search":
		search(ctx, clients, *queries, *conc)
	case "write":
		write(ctx, clients, *duration, *conc, *out, *prefix, *readProbes)
	case "issue-restore-key":
		keyCtx, cancel := context.WithTimeout(ctx, 15*time.Second)
		defer cancel()
		key, _, err := clients[0].CreateKey(keyCtx, "restore-check", []string{"*"}, false, 0)
		if err != nil {
			log.Fatal(err)
		}
		// The key is committed once CreateKey returns, but a follower may
		// not have applied it yet. Wait until every server accepts it, so
		// a checkpoint taken next includes it on every node.
		os.Setenv("NUCLADB_API_KEY", key)
		for i, c := range connect() {
			for {
				if _, err := c.Count(keyCtx); err == nil {
					break
				} else if keyCtx.Err() != nil {
					log.Fatalf("server %d never accepted the new key: %v", i, err)
				}
				time.Sleep(100 * time.Millisecond)
			}
		}
		fmt.Println(key)
	case "verify":
		if !verify(ctx, clients, *acked, *minCount, *includeSeed) {
			os.Exit(1)
		}
	default:
		log.Fatalf("unknown command %q", cmd)
	}
}

func connect() []*client.Client {
	pem, err := os.ReadFile(*ca)
	if err != nil {
		log.Fatal(err)
	}
	pool := x509.NewCertPool()
	if !pool.AppendCertsFromPEM(pem) {
		log.Fatalf("no certificate in %s", *ca)
	}
	var out []*client.Client
	for _, a := range strings.Split(*addrs, ",") {
		c, err := client.New(a, client.WithTLS(&tls.Config{RootCAs: pool}), client.WithAPIKey(os.Getenv("NUCLADB_API_KEY")), client.WithBatchSize(500))
		if err != nil {
			log.Fatal(err)
		}
		out = append(out, c)
	}
	return out
}

// vector i of the loaded set; the same on every run.
func vector(i int) []float32 {
	r := rand.New(rand.NewPCG(uint64(i), 7))
	v := make([]float32, *dim)
	for j := range v {
		v[j] = r.Float32()*2 - 1
	}
	return v
}

func load(ctx context.Context, c *client.Client) {
	start := time.Now()
	const step = 5000
	for lo := 0; lo < *n; lo += step {
		var batch []client.Vector
		for i := lo; i < min(lo+step, *n); i++ {
			batch = append(batch, client.Vector{ID: fmt.Sprint("v", i), Values: vector(i), Metadata: client.Metadata{"bucket": i % 10}})
		}
		if _, err := c.Upsert(ctx, batch); err != nil {
			log.Fatal(err)
		}
	}
	took := time.Since(start)
	fmt.Printf("loaded %d vectors of %d numbers in %.1fs: %.0f vectors/s\n", *n, *dim, took.Seconds(), float64(*n)/took.Seconds())
}

func cosineDist(a, b []float32) float32 {
	var dot, na, nb float32
	for i := range a {
		dot, na, nb = dot+a[i]*b[i], na+a[i]*a[i], nb+b[i]*b[i]
	}
	if na == 0 || nb == 0 {
		return 1
	}
	return 1 - dot/(sqrt(na)*sqrt(nb))
}

func sqrt(x float32) float32 {
	z := x
	for range 20 {
		z = (z + x/z) / 2
	}
	return z
}

func search(ctx context.Context, clients []*client.Client, queries, conc int) {
	set := make([][]float32, *n)
	for i := range set {
		set[i] = vector(i)
	}
	qs := make([][]float32, queries)
	truth := make([][]string, queries)
	for q := range qs {
		qs[q] = vector(1_000_000 + q)
		ids := make([]int, *n)
		for i := range ids {
			ids[i] = i
		}
		dist := make([]float32, *n)
		for i := range dist {
			dist[i] = cosineDist(qs[q], set[i])
		}
		slices.SortFunc(ids, func(a, b int) int {
			switch {
			case dist[a] < dist[b]:
				return -1
			case dist[a] > dist[b]:
				return 1
			}
			return a - b
		})
		for _, i := range ids[:10] {
			truth[q] = append(truth[q], fmt.Sprint("v", i))
		}
	}

	lat := make([]time.Duration, queries)
	hits := make([]int, queries)
	var next atomic.Int64
	var wg sync.WaitGroup
	start := time.Now()
	for w := range conc {
		wg.Add(1)
		go func() {
			defer wg.Done()
			c := clients[w%len(clients)]
			for {
				q := int(next.Add(1) - 1)
				if q >= queries {
					return
				}
				t := time.Now()
				// Only the loaded set has a bucket: writes made since
				// aren't in the exact answer, so they're filtered out.
				opts := client.SearchOptions{TopK: 10}
				if *filter {
					opts.Filters = []client.Filter{client.Exists("bucket")}
				}
				ms, err := c.Search(ctx, qs[q], opts)
				lat[q] = time.Since(t)
				if err != nil {
					log.Fatal(err)
				}
				for _, m := range ms {
					if slices.Contains(truth[q], m.ID) {
						hits[q]++
					}
				}
			}
		}()
	}
	wg.Wait()
	took := time.Since(start)
	total := 0
	for _, h := range hits {
		total += h
	}
	slices.Sort(lat)
	fmt.Printf("%d searches, %d clients: recall@10 %.3f, %.0f QPS, p50 %s, p95 %s, p99 %s\n",
		queries, conc, float64(total)/float64(10*queries), float64(queries)/took.Seconds(),
		pct(lat, 50), pct(lat, 95), pct(lat, 99))
}

func pct(sorted []time.Duration, p int) time.Duration {
	if len(sorted) == 0 {
		return 0
	}
	return sorted[min(len(sorted)-1, len(sorted)*p/100)].Round(10 * time.Microsecond)
}

// write inserts unique ids from conc clients until duration passes. A
// failed write is retried, moving to the next server, for up to 30s; only
// a confirmed write's id goes to out.
func write(ctx context.Context, clients []*client.Client, duration time.Duration, conc int, out, prefix string, readProbes bool) {
	f, err := os.Create(out)
	if err != nil {
		log.Fatal(err)
	}
	var (
		mu       sync.Mutex
		lat      []time.Duration
		ackedN   atomic.Int64
		retries  atomic.Int64
		failed   atomic.Int64
		lastAck  time.Time
		maxGap   time.Duration
		latestID atomic.Pointer[string]
		perSec   atomic.Int64
		start    = time.Now()
		deadline = start.Add(duration)
	)
	lastAck = start
	var probes <-chan bool
	if readProbes {
		probes = probeReads(ctx, clients, deadline, &latestID)
	}
	done := make(chan struct{})
	go func() {
		tick := time.NewTicker(time.Second)
		defer tick.Stop()
		for {
			select {
			case <-done:
				return
			case t := <-tick.C:
				fmt.Printf("t=%2.0fs acked/s=%d retries=%d\n", t.Sub(start).Seconds(), perSec.Swap(0), retries.Load())
			}
		}
	}()
	var wg sync.WaitGroup
	for w := range conc {
		wg.Add(1)
		go func() {
			defer wg.Done()
			r := rand.New(rand.NewPCG(uint64(w), 9))
			node := w
			for seq := 0; time.Now().Before(deadline); seq++ {
				id := fmt.Sprintf("%s%d-%d", prefix, w, seq)
				v := make([]float32, *dim)
				for j := range v {
					v[j] = r.Float32()
				}
				t := time.Now()
				var err error
				for time.Since(t) < 30*time.Second {
					wctx, cancel := context.WithTimeout(ctx, 5*time.Second)
					err = clients[node%len(clients)].Insert(wctx, client.Vector{ID: id, Values: v})
					cancel()
					if err == nil {
						break
					}
					retries.Add(1)
					node++
					time.Sleep(100 * time.Millisecond)
				}
				if err != nil {
					failed.Add(1)
					log.Printf("write %s gave up: %v", id, err)
					continue
				}
				now := time.Now()
				ackedN.Add(1)
				perSec.Add(1)
				mu.Lock()
				observed := time.Now()
				maxGap = max(maxGap, observed.Sub(lastAck))
				lastAck = observed
				if readProbes {
					confirmedID := id
					latestID.Store(&confirmedID)
				}
				lat = append(lat, now.Sub(t))
				if _, err := fmt.Fprintln(f, id); err != nil {
					log.Fatalf("record acknowledged write %s: %v", id, err)
				}
				mu.Unlock()
			}
		}()
	}
	wg.Wait()
	close(done)
	if err := f.Close(); err != nil {
		log.Fatalf("close acknowledgement file: %v", err)
	}
	// A stall that lasts to the end has no confirmation after it.
	maxGap = max(maxGap, deadline.Sub(lastAck))
	slices.Sort(lat)
	probesOK := probes == nil || <-probes
	fmt.Printf("confirmed %d writes in %s (%.0f/s), %d retried attempts, %d gave up; longest pause between confirmations %s; latency p50 %s, p95 %s, p99 %s, max %s\n",
		ackedN.Load(), duration, float64(ackedN.Load())/duration.Seconds(), retries.Load(), failed.Load(),
		maxGap.Round(time.Millisecond), pct(lat, 50), pct(lat, 95), pct(lat, 99), pct(lat, 100))
	if !probesOK {
		os.Exit(1)
	}
}

// verify reads every confirmed id back through each server in turn.
func verify(ctx context.Context, clients []*client.Client, acked string, minCount int64, includeSeed bool) bool {
	f, err := os.Open(acked)
	if err != nil {
		log.Fatal(err)
	}
	var ids []string
	sc := bufio.NewScanner(f)
	for sc.Scan() {
		ids = append(ids, sc.Text())
	}
	f.Close()
	if err := sc.Err(); err != nil {
		log.Fatalf("read acknowledgement file: %v", err)
	}
	if len(ids) == 0 {
		log.Fatal("no acknowledged writes to verify")
	}
	if includeSeed {
		for i := range *n {
			ids = append(ids, fmt.Sprintf("v%d", i))
		}
	}
	ok := true
	for i, c := range clients {
		missing := 0
		byShard := map[int]int{}
		for lo := 0; lo < len(ids); lo += 1000 {
			batch := ids[lo:min(lo+1000, len(ids))]
			var got map[string]client.Vector
			for attempt := 0; ; attempt++ {
				got, err = c.GetMany(ctx, batch)
				if err == nil || attempt == 20 || !errors.Is(err, client.ErrUnavailable) {
					break
				}
				time.Sleep(500 * time.Millisecond)
			}
			if err != nil {
				log.Fatalf("server %d: %v", i, err)
			}
			for _, id := range batch {
				if _, found := got[id]; !found {
					missing++
					if n, _, err := engine.ParseID(id); err == nil {
						byShard[router.ShardFor(n, *shards)]++
					}
					if missing <= 5 {
						fmt.Printf("server %d: expected record %s is missing\n", i, id)
					}
				}
			}
		}
		count, err := c.Count(ctx)
		if err != nil {
			log.Fatalf("server %d: %v", i, err)
		}
		fmt.Printf("server %d: %d of %d expected records read back, %d missing; count %d\n", i, len(ids)-missing, len(ids), missing, count)
		if missing > 0 {
			fmt.Printf("server %d: missing by shard %v\n", i, byShard)
		}
		if count < minCount {
			fmt.Printf("server %d: count %d is below the %d expected\n", i, count, minCount)
		}
		ok = ok && missing == 0 && count >= minCount
	}
	return ok
}
