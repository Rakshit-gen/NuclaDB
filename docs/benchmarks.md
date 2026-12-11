# Benchmarks

[December 2026 SIFT-1M comparison of NuclaDB v1.1.0 and Qdrant v1.20.3](benchmark-sift1m-v1.1.0.md) includes recall-target results, pass-level data, hardware, and reproduction commands.

How NuclaDB compares with Qdrant, how it was measured, and how the numbers got here. The short version is in the [README](../README.md#how-fast-is-it).

NuclaDB against a real Qdrant 1.19 on SIFT-1M (1,000,000 vectors, 128
dims, the standard 10,000 queries with their official groundtruth). Local
numbers from an Apple M4 (10 cores, 16 GB), measured 2026-11-28, not
production. Both engines run as their own server processes and are driven
over gRPC, with the same HNSW settings (M=16, ef_construct=200), one
graph each, and builds capped at 4 threads:

```sh
# from bench/, after SIFT1M=1 ./download.sh
go build -o ../bin/nucladbd ../cmd/nucladbd
cd cmd/compare && go run . -nucladbd=../../../bin/nucladbd -qdrant=../../.qdrant-bin/qdrant \
  -data=../../data/sift -threads=4 -out=../../results-sift1m.md
# add -index=sq8 for the sq8 index, and -qdrant-sq to give Qdrant int8 quantization too
```

Single connection, sequential queries. Each ef gets one warm-up pass, then
5 measured passes over all 10,000 queries; QPS is the median pass (min-max
in brackets), p50/p95 are over all 50,000 measured queries.

**Default index (HNSW over full vectors) vs Qdrant defaults:**

| ef | NuclaDB recall@10 | Qdrant recall@10 | NuclaDB QPS | Qdrant QPS | NuclaDB p50 / p95 | Qdrant p50 / p95 |
|---|---|---|---|---|---|---|
| 10 | 0.724 | 0.723 | 8230 (7586-8373) | 5108 (4661-5465) | 0.12 / 0.16 ms | 0.18 / 0.27 ms |
| 20 | 0.851 | 0.850 | 7343 (7226-7561) | 4049 (3855-4111) | 0.13 / 0.17 ms | 0.24 / 0.34 ms |
| 50 | 0.955 | 0.954 | 5689 (5577-5827) | 2493 (2437-2528) | 0.18 / 0.20 ms | 0.40 / 0.50 ms |
| 100 | 0.986 | 0.988 | 2786 (2779-2808) | 1615 (1600-1625) | 0.36 / 0.44 ms | 0.63 / 0.75 ms |
| 200 | 0.997 | 0.996 | 1713 (1663-1976) | 996 (992-1112) | 0.58 / 0.72 ms | 1.02 / 1.24 ms |

**`-index sq8` vs Qdrant defaults.** sq8 searches the graph over one-byte
codes and re-checks the best 30 candidates against full vectors, which
stay in a file on disk:

| ef | NuclaDB sq8 recall@10 | Qdrant recall@10 | NuclaDB sq8 QPS | Qdrant QPS |
|---|---|---|---|---|
| 10 | 0.722 | 0.722 | 8490 (5479-9299) | 5326 (5280-5598) |
| 20 | 0.852 | 0.851 | 7229 (6515-7583) | 4124 (4108-4247) |
| 50 | 0.955 | 0.954 | 5143 (3568-5313) | 2414 (2409-2451) |
| 100 | 0.986 | 0.986 | 3430 (3336-3475) | 1630 (1623-1639) |
| 200 | 0.996 | 0.996 | 1845 (1778-1890) | 1008 (996-1119) |

**`-index sq8` vs Qdrant with int8 quantization** (`always_ram`, vectors
on disk, rescoring with oversampling 3):

| ef | NuclaDB sq8 recall@10 | Qdrant int8 recall@10 | NuclaDB sq8 QPS | Qdrant int8 QPS |
|---|---|---|---|---|
| 50 | 0.955 | 0.955 | 5485 (5378-5496) | 4350 (4281-4404) |
| 100 | 0.986 | 0.987 | 3577 (3528-3610) | 2700 (2677-2736) |
| 200 | 0.997 | 0.997 | 1900 (1893-1907) | 1730 (1717-1743) |

Rows below ef 50 are left out of this table because the two don't do the
same work there: oversampling makes Qdrant fetch at least 30 candidates
whatever ef is, so at ef 10 it searches about three times harder (recall
0.906 against 0.721). They're in
[`bench/results-sift1m-sq8-int8.md`](../bench/results-sift1m-sq8-int8.md).

**Memory and build**, after the queries above:

| Setup | Build time | RSS | Footprint |
|---|---|---|---|
| NuclaDB HNSW | 2m10s | 775-817 MB | 798-807 MB |
| NuclaDB sq8 | 2m3s-2m5s | 424-440 MB | 154-165 MB |
| Qdrant defaults | 3m30s-4m3s | 715-719 MB | 108-110 MB |
| Qdrant int8 | 1m49s | 850 MB | 242 MB |

RSS counts every page the process has in memory, including file pages the
OS can drop at any time. Footprint (macOS's `footprint` tool, what
Activity Monitor shows) leaves those out.

What this shows: at equal recall NuclaDB answers 1.6-2.3x more queries per
second than Qdrant's defaults with either index, and 1.1-1.3x more than
Qdrant int8 from ef 50 up. With sq8 it uses the least RSS of the four
setups. Qdrant's defaults keep the smallest footprint (about 110 MB
against sq8's 155-165 MB), and NuclaDB's HNSW index keeps every vector in
memory (about 800 MB). Build times are rough: Qdrant's default build
moved between 2m43s and 4m20s across runs on identical settings.

Earlier runs, kept for the record (same harness, but run under `nice -n
15`, which on Apple Silicon tends to put both servers on efficiency cores):

| run | NuclaDB QPS at ef 10 / 100 / 200 | Qdrant QPS at ef 10 / 100 / 200 | builds (NuclaDB / Qdrant) |
|---|---|---|---|
| 2026-11-01 | 5818 / 1348 / 800 | 4828 / 1578 / 969 | 5m53s / 2m43s |
| 2026-11-02 | 6429 / 1204 / 717 | 4568 / 1585 / 967 | 5m34s / 3m29s |

Qdrant's own numbers barely moved between the niced runs and this one, so
NuclaDB's jump comes from the search-path changes below, not from
dropping `nice`.

**What changed in the search path.** Measured in-process on SIFT-1M
(`engine.Store.Search`, one query at a time, 4 threads for the build),
each step against the one before it:

| change | ef=100 search | build |
|---|---|---|
| vectors in flat 8 MB blocks, reused visited sets and heaps, NEON L2 kernel (2.5x faster than the unrolled Go loop at 128 dims), parallel batch linking | 497 µs | 3m53s |
| layer-0 links in flat slot-indexed blocks: one memory access per neighbor list instead of three pointer hops | 335 µs | 3m07s |
| prefetch every 128-byte cache line of each neighbor's vector before scoring, not just the first (measured on a graph restored from a snapshot, 337 µs before) | 274 µs | |

The same 100K-vector test at the commit before this work took 727 µs at
ef=100; the first row's changes alone brought it to 325 µs. An earlier
version of this README showed a 2.3-2.6x in-process gain whose
before-numbers came from a one-thread run that doesn't agree with the old
server's own results, so that table is withdrawn. Over gRPC each query
still pays about 60-140 µs of loopback round trip on this machine (an
empty RPC costs about 62 µs), which Qdrant pays too.

Three settings would each have made this comparison unfair, and earlier
versions of this README were affected by them:

- **Qdrant's segments.** By default Qdrant splits a collection into
  several segments, each its own HNSW graph (5 on this machine), and
  searches every one at the requested ef before merging. Its "ef=10" was
  then about five times NuclaDB's search work. With those defaults Qdrant
  reached recall 0.82 at ef=10 against NuclaDB's 0.71, and was about 2.9x
  faster at equal recall, partly because it searches segments in
  parallel. The harness now sets `default_segment_number: 1` and checks
  that one indexed segment holds every point.
- **REST vs gRPC.** Qdrant used to be driven over REST/JSON while NuclaDB
  used gRPC. Moving Qdrant to gRPC raised its QPS 25-34% at 10K.
- **`full_scan_threshold` and `indexing_threshold`.** Their defaults make
  Qdrant skip the HNSW index on small collections and answer by brute
  force, which gave it 1.0 recall at every ef and a build time that was
  only point ingest. Both are set so Qdrant always builds and uses HNSW,
  and build time waits for indexing to finish.

## SIFT-small (10K vectors)

Same harness and settings on the 10,000-vector SIFT-small set, 100
queries (`-data=../../data/siftsmall`), measured 2026-11-28. At this size
almost any index reaches near-perfect recall, so treat it as a smoke test:

| ef | NuclaDB recall@10 | Qdrant recall@10 | NuclaDB QPS | Qdrant QPS |
|---|---|---|---|---|
| 10 | 0.935 | 0.929 | 8490 | 6885 |
| 50 | 0.996 | 0.996 | 7155 | 5697 |
| 100 | 0.998 | 1.000 | 5642 | 4924 |
| 200 | 1.000 | 1.000 | 4199 | 4159 |

Build: NuclaDB 0.40s, Qdrant 0.82s. RSS 40 MB against 122 MB. With 100
queries per pass these QPS figures are noisy; an earlier run on a quieter
moment measured both engines about 1.8x higher. Here sq8 loses to Qdrant
int8 from ef 50 up (3,824 against 5,936 QPS at ef 100,
[`bench/results-sq8-int8.md`](../bench/results-sq8-int8.md)): the 1M lead
doesn't hold at this size. NuclaDB's own build of this set went
from 43.9s to 3.2s by sharing one WAL fsync per batch instead of one per
vector, then to about 0.4s through faster distance kernels, a slice-based
graph layout and a parallel batch build (`hnsw.Graph.InsertBatch`). Full
tables are in [`bench/results-sift1m.md`](../bench/results-sift1m.md) and
[`bench/results.md`](../bench/results.md); methodology is in
[`bench/README.md`](../bench/README.md).

## Concurrent throughput

The table above is single-connection and sequential (latency-bound).
`bench/cmd/loadtest` is the closed-loop version: a pool of gRPC
connections, N workers looping searches for a fixed window, against the
same real `nucladbd`. 10,000 vectors, `ef=100` (recall@10 1.000),
median of three runs on a 10-core machine shared by the load generator,
server, and mock:

| connections | searches/s | p50 | p99 |
|---|---|---|---|
| 1 | 3,800 | 0.26 ms | 0.54 ms |
| 8 | 16,450 | 0.46 ms | 1.2 ms |
| 16 | 18,260 | 0.72 ms | 2.9 ms |
| 32 | 20,900 | 1.3 ms | 5.7 ms |
| 64 | 20,000 | 2.4 ms | 14 ms |
| 128 | 21,900 | 4.4 ms | 30 ms |

Throughput levels off around **~21,000 searches/s** (peak 23,300); past
~32 connections, added concurrency buys latency, not throughput.
Searches hold the HNSW graph's read lock for the whole traversal; an
insert now takes the write lock only to link a node in, after finding
its neighbors without it. A 60-second sustained run at
128 connections held ~22,100 searches/s with **0 errored requests**.
Full numbers, including a mixed read/write run, are in
[`bench/results-loadtest.md`](../bench/results-loadtest.md).

## Cluster on separate machines

3 nodes and 1 client on Google Cloud n2-standard-4 VMs, TLS, 8 shards
with 2 copies, writes waiting for a replica. Searches at 32 clients,
writes for 20 s; two rounds each.

| Build | searches/s | p99 | writes/s, 12 writers | writes/s, 48 writers |
|---|---|---|---|---|
| main | 2,113-2,195 | 32-35 ms | 717-755 | 1,239-1,268 |
| experiment/perf-targets | 3,236-3,256 | 20-21 ms | 844-846 | 1,700-1,707 |

Each change measured on its own, the kill -9 fault test and the raw data
are in [`bench/results-perf-targets.md`](../bench/results-perf-targets.md).

Product quantization: 57.7% recall@10 at a 16x memory reduction with flat
PQ alone, 99.3% when the top 100 codes are re-ranked against full vectors
(`pq.Index.SearchRerank`). `pq.IVFIndex` adds an inverted file so a search
scans only the lists nearest the query instead of every code. See
[`writeups/03-product-quantization-cost.md`](writeups/03-product-quantization-cost.md).
`nucladbd -index pq` serves tenants this way; numbers are in
[`docs/features/compression.md`](features/compression.md).
