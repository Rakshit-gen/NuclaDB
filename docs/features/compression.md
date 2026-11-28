# Compression

Source: [`internal/index/hnsw/sq.go`](../../internal/index/hnsw/sq.go),
[`internal/index/pq`](../../internal/index/pq),
[`internal/index/hnsw/pq.go`](../../internal/index/hnsw/pq.go)

NuclaDB has two compressed indexes. Start with sq8: it costs no speed.

## sq8: one byte per number

`nucladbd -index sq8` (or `create-tenant -index=sq8`) keeps the same HNSW
graph, but walks it over codes instead of full vectors: each number
becomes one byte, scaled between that dimension's smallest and largest
value, so a vector takes a quarter of the space. The full vectors go to
a file next to the tenant's data. Each search re-checks its best
`3 x top_k` candidates against them, reading them from the file six at a
time. It works with the cosine and l2 metrics, not dot.

SIFT-1M against Qdrant, same harness as the [README](../../README.md#benchmarks),
measured 2026-11-28
([`bench/results-sift1m-sq8.md`](../../bench/results-sift1m-sq8.md)):

| ef_search | sq8 recall | HNSW recall | sq8 searches/s | HNSW searches/s | Qdrant searches/s |
|---|---|---|---|---|---|
| 10 | 72.2% | 72.4% | 8,490 | 8,230 | 5,326 |
| 50 | 95.5% | 95.5% | 5,143 | 5,689 | 2,414 |
| 100 | 98.6% | 98.6% | 3,430 | 2,786 | 1,630 |
| 200 | 99.6% | 99.7% | 1,845 | 1,713 | 1,008 |

| | sq8 | HNSW | Qdrant |
|---|---|---|---|
| Build | 2 min 5 s | 2 min 10 s | 4 min 3 s |
| RSS after the searches | 424-440 MB | 775-817 MB | 718 MB |
| Footprint after the searches | 154-165 MB | 798-807 MB | 109-110 MB |

Recall and speed match the full-vector graph, within run-to-run noise, at
about half the memory. RSS counts file pages the OS can drop whenever it
needs the room; footprint leaves them out, and there Qdrant is still
smaller.

**Limits.** When the OS has dropped the vector file from its cache, each
re-check read goes to the disk. That made ef 200 about 25% slower on a
machine short on memory. At 10,000 vectors Qdrant with int8 quantization is faster
from ef 50 up ([`bench/results-sq8-int8.md`](../../bench/results-sq8-int8.md)).

## PQ: 16 bytes per vector

`nucladbd -index pq` (or `create-tenant -index=pq`) builds a PQ index
instead of an HNSW graph. It works with the cosine and l2 metrics, not
dot. Full vectors go to a file on disk and are read back only to re-check the
best candidates. At 1M vectors it uses 43% of HNSW's memory and builds in
64% of the time, in exchange for 5 to 11 times slower searches. See [In the server](#in-the-server).

## The idea

A vector of 64 numbers takes 256 bytes. Product quantization (PQ) cuts it
into 16 short pieces and replaces each piece with the number of the
closest match from a small, learned list of 256 typical pieces. Each
number fits in one byte, so the whole vector becomes 16 bytes: 16 times
smaller, always, whatever the data.

The price is accuracy, because each piece is now an approximation.

## Measured

3,000 random vectors of 64 numbers, 16 bytes per vector (16 times
smaller), checked against exact search:

| Method | Right answers (recall@10) |
|---|---|
| Compressed codes only | 57.7% |
| Codes pick the best 50, then re-check them with full vectors | 96.0% |
| Re-check the best 100 | 99.3% |
| Re-check the best 200 | 100% |

So compression alone gets a bit more than half right, but using it as a
fast first pass and checking the top 100 with the real vectors gets 99.3%.
That works well when the full vectors live somewhere cheap, like a file on
disk, and only the small codes stay in memory.

## Skipping most of the codes (IVF)

Even small codes are slow to scan one by one. `pq.IVFIndex` first sorts
vectors into groups and only scans the groups nearest the question.

5,000 clustered vectors, 32 groups, re-checking the top 100:

| Groups scanned | Share of data scanned | Right answers |
|---|---|---|
| 1 | about 1/32 | 63.7% |
| 4 | about 1/8 | 87.0% |
| 8 | about 1/4 | 94.3% |
| 32 | all | 99.3% |

## In the server

A PQ tenant scores every vector exactly until it holds 4,096. Then it
trains codes and an inverted file on a sample, and retrains each time it
grows 4 times bigger, up to 256 lists. A search scans the codes in the
lists nearest the query (half of `ef_search`, capped at the list count),
takes the best `4 x ef_search`, and re-checks them against the full
vectors.

SIFT-small (10,000 vectors of 128 numbers, 100 queries), one `nucladbd`
per index on the same machine, one connection sending queries one after
another, from `bench/cmd/compare-pq`:

| | HNSW | PQ |
|---|---|---|
| Build | 0.51 s | 0.91 s |
| Memory after build | 41.0 MB | 39.8 MB |

| ef_search | HNSW recall | PQ recall | HNSW searches/s | PQ searches/s |
|---|---|---|---|---|
| 10 | 93.3% | 87.6% | 7,711 | 6,476 |
| 20 | 97.7% | 97.5% | 8,951 | 5,151 |
| 50 | 99.6% | 100% | 7,654 | 3,509 |
| 100 | 99.8% | 100% | 5,985 | 2,224 |
| 200 | 100% | 100% | 4,229 | 1,468 |

At this size HNSW is faster at every setting, and PQ's build is slower
because it trains. PQ reaches 100% recall sooner because it re-checks
whole lists of candidates. Memory is about the same, since a 10,000-vector graph
has few links.

SIFT-1M (1,000,000 vectors of 128 numbers, 10,000 queries), same setup.
Searches/s is the median of the runs, with the range in brackets. Full
report: [`bench/results-pq-1m.md`](../../bench/results-pq-1m.md).

| | HNSW | PQ |
|---|---|---|
| Build | 2 min 8 s | 1 min 22 s |
| Memory after build | 1,034 MB | 446 MB |

| ef_search | HNSW recall | PQ recall | HNSW searches/s | PQ searches/s | HNSW p95 | PQ p95 |
|---|---|---|---|---|---|---|
| 10 | 72.4% | 77.8% | 8,451 | 1,639 | 0.15 ms | 0.81 ms |
| 20 | 85.3% | 91.4% | 7,439 | 932 | 0.20 ms | 1.39 ms |
| 50 | 95.5% | 98.6% | 5,229 | 461 | 0.24 ms | 2.56 ms |
| 100 | 98.6% | 99.7% | 2,449 | 258 | 0.53 ms | 4.35 ms |
| 200 | 99.7% | 99.9% | 1,506 | 143 | 0.95 ms | 7.47 ms |

PQ uses 43% of HNSW's memory and builds in 64% of the time. It gets
better recall at each `ef_search` but is 5 to 11 times slower, because
every search re-checks `4 x ef_search` candidates against full vectors.
Pick PQ when memory or build time matters more than search speed.

**Where PQ's memory goes.** The full vectors (512 MB) live in a file
next to the tenant's data, not in memory; they're read back only for the
re-check. Of the 446 MB, about 280 MB is live Go heap: the codes,
inverted lists, id maps and metadata. Most of the rest (about 140 MB) is
memory Go freed after loading the vectors but hadn't handed back to the
operating system a minute later.

**Tried and dropped: residual codes.** Encoding each vector's offset from
its list's centre instead of the vector itself raised recall before the
re-check on test data (0.566 to 0.640), but on SIFT-1M recall after the
re-check didn't move at all, and searches were 20% to 28% slower, since
each probed list needs its own distance table.

More detail: [What product quantization cost](../writeups/03-product-quantization-cost.md).
