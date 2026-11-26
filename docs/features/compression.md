# Compression

Source: [`internal/index/pq`](../../internal/index/pq),
[`internal/index/hnsw/pq.go`](../../internal/index/hnsw/pq.go)

`nucladbd -index pq` (or `create-tenant -index=pq`) builds a PQ index
instead of an HNSW graph. It works with the cosine and l2 metrics, not
dot. The server still keeps every full vector in memory, because the
best candidates are re-checked against them. What it saves is the graph:
at 1M vectors that's about half the memory and 36% of the build time, in
exchange for roughly 10 times slower searches. See [In the server](#in-the-server).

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
| Build | 2 min 11 s | 1 min 23 s |
| Memory after build | 1,030 MB | 495 MB |

| ef_search | HNSW recall | PQ recall | HNSW searches/s | PQ searches/s | HNSW p95 | PQ p95 |
|---|---|---|---|---|---|---|
| 10 | 72.5% | 78.4% | 8,332 | 1,570 | 0.19 ms | 1.23 ms |
| 20 | 85.2% | 91.8% | 5,936 | 932 | 0.28 ms | 1.48 ms |
| 50 | 95.5% | 98.7% | 5,377 | 438 | 0.27 ms | 2.86 ms |
| 100 | 98.6% | 99.7% | 2,502 | 242 | 0.51 ms | 4.89 ms |
| 200 | 99.6% | 99.9% | 1,565 | 133 | 0.89 ms | 8.68 ms |

The full vectors alone are 512 MB (1M x 128 x 4 bytes), so PQ's 495 MB is
almost all vectors, and the HNSW graph's links are the other half of
HNSW's number. PQ gets better recall at each `ef_search` but is 5 to 12
times slower, because every search re-checks `4 x ef_search` candidates
against full vectors. Pick PQ when memory or build time matters more
than search speed. Other work was running on the machine during the PQ
half of this run, so its searches/s may read a little low.

The next step is keeping full vectors on disk for PQ tenants, so only
the 16-byte codes stay in RAM.

More detail: [What product quantization cost](../writeups/03-product-quantization-cost.md).
