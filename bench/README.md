# Benchmarks

`results.md` in this directory is a real, committed benchmark run against
Qdrant; `results-cluster.md` is a real, committed run of NuclaDB
single-node vs. a real multi-node NuclaDB cluster. This file explains how
to reproduce both.

## Reproducing: NuclaDB vs Qdrant

```sh
./download.sh                              # fetches siftsmall dataset + a native Qdrant binary
go build -o ../bin/nucladbd ../cmd/nucladbd  # from bench/
cd cmd/compare
go run . -nucladbd=../../../bin/nucladbd -qdrant=../../.qdrant-bin/qdrant -data=../../data/siftsmall
```

This starts a real `nucladbd` and a real `qdrant` as subprocesses, loads
the same 10,000-vector SIFT dataset into both over their own network APIs
(gRPC for both), sweeps the same `ef` values, and measures recall@10
against the dataset's official groundtruth, QPS, and RSS memory for both.
It writes `results.md` (or the path given to `-out`) and prints the same
tables to stdout.

SIFT-1M (1M vectors, 10K queries, ~550MB extracted) is the same command
pointed at the bigger set. It takes about 15 minutes on an M4 with builds
capped at 4 threads:

```sh
SIFT1M=1 ./download.sh
cd cmd/compare
go run . -nucladbd=../../../bin/nucladbd -qdrant=../../.qdrant-bin/qdrant \
  -data=../../data/sift -threads=4 -out=../../results-sift1m.md
```

`-threads` caps both engines' build threads (nucladbd's `GOMAXPROCS`,
Qdrant's `max_indexing_threads`) so neither gets more cores than the other.

## Reproducing: NuclaDB single-node vs multi-node cluster

```sh
go build -o ../bin/nucladbd ../cmd/nucladbd  # from bench/, if not already built
cd cmd/compare-cluster
go run . -nucladbd=../../../bin/nucladbd -data=../../data/siftsmall -shards=4
```

This runs the same dataset and `ef` sweep against a single `nucladbd`
process, then against a real 4-process cluster (one `nucladbd` per shard)
addressed through the real scatter-gather router
(`internal/cluster/router`) — not an in-process shortcut. It writes
`results-cluster.md` and prints the same tables to stdout.

## Reproducing: concurrent load test

```sh
go build -o ../bin/nucladbd ../cmd/nucladbd  # from bench/, if not already built
go run ./cmd/loadtest
```

Starts a real `nucladbd`, bulk-loads siftsmall, then sweeps concurrency
levels running a closed-loop Search load (plus a mixed read/write run and
a sustained run) over a pool of gRPC connections. Writes
`results-loadtest.md`.

## What's not committed, and why

- `data/` — the SIFT-small and SIFT-1M corpora (texmex.irisa.fr),
  third-party datasets, ~18MB and ~550MB extracted.
- `.qdrant-bin/` — a platform-specific Qdrant binary, 70MB+.

Both are fetched by `download.sh` and are `.gitignore`d.

## Design notes

- **Both systems are benchmarked over their real network APIs**, not an
  in-process shortcut through NuclaDB's graph — the numbers reflect what a
  real client actually experiences, including (de)serialization and
  network round-trips.
- **Qdrant is held to one segment.** Its default splits a collection into
  several segments (5 on a 10-core machine), each its own HNSW graph, and
  searches each one at the requested `ef` before merging. On SIFT-1M that
  made its `ef=10` about five times NuclaDB's search work, so "same ef"
  wasn't the same search. `default_segment_number` is set to 1 and the
  harness checks Qdrant's telemetry for one indexed segment holding every
  point (it also keeps an empty segment for new writes).
- **Qdrant's upserts and searches go over gRPC** with its official Go
  client, like NuclaDB's. Over REST/JSON it was 25-34% slower at 10K.
  Collection setup and the index-progress poll still use REST.
- **Qdrant's `full_scan_threshold` is explicitly forced to HNSW** (see
  `qdrant_backend.go`). Its default lets small collections silently fall
  back to exact brute-force search — undetected, that would have made
  this an exact-vs-approximate comparison rather than HNSW-vs-HNSW. This
  was caught by noticing suspiciously perfect 1.0 recall at every `ef` on
  the first run; see `docs/writeups/` for the full story.
- **Qdrant's `indexing_threshold` is set to 1 KB and build time waits for
  indexing.** The `full_scan_threshold` fix alone wasn't enough: Qdrant
  also skips building an index for segments under `indexing_threshold`
  (10,000 KB by default), so earlier runs timed point ingest against
  NuclaDB's full HNSW build, and Qdrant's searches were still brute force.
  The harness now polls until `indexed_vectors_count` covers every vector.
- **Each ef runs one warm-up pass and then `-iterations` measured passes
  (default 5).** QPS is the median pass, with min-max shown; p50/p95
  latency is over every measured query. A single pass was too noisy:
  Qdrant once read 5,214 / 1,956 / 4,730 QPS at ef 50 / 100 / 200.
- **`cmd/compare`'s QPS is single-connection and sequential** — it
  measures latency-bound throughput. For saturated concurrent throughput
  and tail latency, `cmd/loadtest` runs a closed-loop load generator (a
  pool of gRPC connections, N workers, fixed window, p50/p90/p99/max)
  against the same real `nucladbd`; results in `results-loadtest.md`.
- Recall at only 10,000 vectors converges close to 1.0 for both engines
  by moderate `ef`, so `results.md` is a smoke test. `results-sift1m.md`
  is the comparison to read.

## Engine regression tests and micro-benchmarks

`internal/engine/regression_test.go` builds a seeded corpus of 4,000
16-number vectors, each with a year, a category, text, a sparse vector
and a named vector. It reopens the engine before searching, so the
searches run on what a restart rebuilds.

- `TestFilteredSearchRecall` and `TestNamedSearchRecall` fail if
  recall@10 against an exact scan drops below 0.95, for no filter, `eq`,
  `in`, narrow and broad ranges, a combined filter, `exists`, and named
  vectors. They run with the normal `go test`. All score 0.998 to
  1.000. Breaking the range index on purpose (`gte` read as `gt`) drops
  the `range 10%` case to 0.760, so the test catches it.
- The same corpus backs the benchmarks:

```sh
GOMAXPROCS=1 go test -run '^$' -bench 'FilteredSearch|SearchKinds' -benchtime=2000x ./internal/engine
```

Apple M4, one core, ef 64, top 10, in µs per search. The `before`
column is the commit that added these benchmarks. They showed that a
filter matching most of a small tenant was scanned exactly instead of
walked; `after` scans exactly only filters matching at most half the
tenant.

| Search | Before | After |
|---|---|---|
| no filter | 20.7 | 20.1 |
| `eq`, 10% match | 33.5 | 34.3 |
| `in`, 20% | 79.8 | 82.4 |
| range, 4% | 19.0 | 19.6 |
| range, 10% | 46.5 | 48.1 |
| range, 90% | 421.2 | 35.5 |
| `eq` and range | 37.6 | 39.7 |
| `exists`, 100% | 311.2 | 24.1 |
| keyword (BM25), 2 terms | 91.5 | 88.9 |
| sparse, 2 terms | n/a | 10.9 |
| named vector | 14.3 | 13.6 |

The sparse benchmark had a bug in the first run (repeated indices) and
has no `before` number.


## Reproducing the audit workloads

`download.sh` verifies the extracted SIFT files and selects Qdrant
1.19.0. The existing SIFT reports remain the sequential baselines. Add
`-raw /tmp/compare.json` to `cmd/compare` to save the per-pass QPS and
run parameters. The harness reports duration fields in nanoseconds.

```sh
go run ./cmd/loadtest -data ./data/siftsmall -arrivals 2000 -conns 16 \
  -duration 30s -filter-buckets 100 -churn 0.05 -memory-limit 512MiB \
  -recovery > /tmp/open-loop.json
```

Use `-data` with a representative embedding corpus in the same fvecs
layout. Open-loop latency includes queue time. Dropped arrivals and
failed RPCs are counted separately. Bucket workloads measure serving
latency. Sequential recall uses the matching ground-truth file. The
recovery time includes a process kill, restart, and successful Get.
Fitting a Go memory limit is independent of the reported process RSS.
