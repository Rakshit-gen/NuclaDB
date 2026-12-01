# NuclaDB vs Qdrant: sift benchmark

Real measurements from running both systems over gRPC on the same machine, same dataset, same recall@10 target — not estimates.

1000000 base vectors, 10000 queries, dim=128.

## Build

| Backend | Build time | RSS after build | Footprint after build |
|---|---|---|---|
| NuclaDB | 4m6.690333133s | 815.9 MB | n/a |
| Qdrant | 5m18.240458884s | 2087.4 MB | n/a |

## Recall / QPS / memory vs ef

| ef | NuclaDB recall@10 | Qdrant recall@10 | NuclaDB QPS | Qdrant QPS | NuclaDB p50 / p95 | Qdrant p50 / p95 | NuclaDB RSS | Qdrant RSS | NuclaDB footprint | Qdrant footprint |
|---|---|---|---|---|---|---|---|---|---|---|
| 10 | 0.7254 | 0.7257 | 3172 (3155-3175) | 2653 (2634-2682) | 0.31 / 0.37 ms | 0.37 / 0.43 ms | 819.3 MB | 715.6 MB | n/a | n/a |
| 20 | 0.8516 | 0.8526 | 2736 (2713-2770) | 2418 (2398-2426) | 0.36 / 0.43 ms | 0.41 / 0.47 ms | 819.3 MB | 714.9 MB | n/a | n/a |
| 50 | 0.9551 | 0.9554 | 2064 (2028-2066) | 1871 (1861-1879) | 0.48 / 0.59 ms | 0.54 / 0.61 ms | 810.4 MB | 715.0 MB | n/a | n/a |
| 100 | 0.9862 | 0.9870 | 1462 (1435-1474) | 1437 (1402-1446) | 0.68 / 0.88 ms | 0.71 / 0.81 ms | 832.7 MB | 715.2 MB | n/a | n/a |
| 200 | 0.9965 | 0.9965 | 1004 (1002-1009) | 977 (966-994) | 0.99 / 1.33 ms | 1.04 / 1.22 ms | 864.5 MB | 715.0 MB | n/a | n/a |

## Notes

- **RSS and footprint.** RSS counts every page the process has in memory, including clean file pages the OS can drop at any time. Footprint (macOS's `footprint` tool, the number Activity Monitor shows) leaves those out. They differ most for NuclaDB's sq8 index, whose full vectors live in a file and are read back only to rescore the best few candidates.
- **Qdrant's `full_scan_threshold` is set explicitly to 10 (its API-enforced minimum) here.** Its default (10,000 KB) is comfortably above this dataset's raw size (~512000 KB), which means an out-of-the-box comparison at this scale would silently have been exact-search-vs-HNSW, not HNSW-vs-HNSW. Discovered by noticing suspiciously perfect 1.0 recall at every ef on the first run; see the writeup.
- **Qdrant's `indexing_threshold` is set to 1 KB, and its build time runs until every vector is indexed.** Its default (10,000 KB) is also above this dataset's size, so Qdrant never built an HNSW index in earlier runs: its build time was point ingest only (~120ms) and every search was brute force, which is why its recall was 1.0 at every ef. Upserts with wait=true return before indexing, so the harness polls until `indexed_vectors_count` covers every vector.
- **NuclaDB builds through BatchUpsert in batches of 500.** Each batch shares one WAL fsync, and the graph searches for the batch's neighbors on every core before linking them in order (`hnsw.Graph.InsertBatch`).
- **Qdrant is held to one segment** (`default_segment_number: 1`), so both engines search one HNSW graph per query. Its default on this machine is 5 segments, each searched at the requested ef and then merged, which made its ef=10 about five times the search work of NuclaDB's.
- **Both engines are driven over gRPC.** Qdrant's upserts and searches use its official Go client (`github.com/qdrant/go-client`); only collection setup and the index-progress poll use its REST API.
