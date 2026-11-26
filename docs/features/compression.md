# Compression

Source: [`internal/index/pq`](../../internal/index/pq),
[`internal/index/hnsw/pq.go`](../../internal/index/hnsw/pq.go)

`nucladbd -index pq` (or `create-tenant -index=pq`) builds a PQ index
instead of an HNSW graph. It works with the cosine and l2 metrics, not
dot. The server still keeps every full vector in memory, because the
best candidates are re-checked against them, so today this saves the
graph build and its links, not memory. See [In the server](#in-the-server).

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
whole lists of candidates. Memory is about the same: the next step is
keeping full vectors on disk for PQ tenants, so only the codes stay in
RAM.

More detail: [What product quantization cost](../writeups/03-product-quantization-cost.md).
