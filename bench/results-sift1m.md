# NuclaDB vs Qdrant: sift benchmark

Real measurements from running both systems over gRPC on the same machine, same dataset, same recall@10 target — not estimates.

1000000 base vectors, 10000 queries, dim=128.

## Build

| Backend | Build time | RSS after build | Footprint after build |
|---|---|---|---|
| NuclaDB | 2m10.4969015s | 810.1 MB | 805.3 MB |
| Qdrant | 3m29.819220166s | 2046.2 MB | 384.8 MB |

## Recall / QPS / memory vs ef

| ef | NuclaDB recall@10 | Qdrant recall@10 | NuclaDB QPS | Qdrant QPS | NuclaDB p50 / p95 | Qdrant p50 / p95 | NuclaDB RSS | Qdrant RSS | NuclaDB footprint | Qdrant footprint |
|---|---|---|---|---|---|---|---|---|---|---|
| 10 | 0.7238 | 0.7234 | 8230 (7586-8373) | 5108 (4661-5465) | 0.12 / 0.16 ms | 0.18 / 0.27 ms | 816.8 MB | 716.6 MB | 807.4 MB | 110.1 MB |
| 20 | 0.8514 | 0.8502 | 7343 (7226-7561) | 4049 (3855-4111) | 0.13 / 0.17 ms | 0.24 / 0.34 ms | 811.5 MB | 715.8 MB | 807.4 MB | 109.1 MB |
| 50 | 0.9552 | 0.9544 | 5689 (5577-5827) | 2493 (2437-2528) | 0.18 / 0.20 ms | 0.40 / 0.50 ms | 803.0 MB | 715.8 MB | 807.4 MB | 109.1 MB |
| 100 | 0.9861 | 0.9875 | 2786 (2779-2808) | 1615 (1600-1625) | 0.36 / 0.44 ms | 0.63 / 0.75 ms | 775.0 MB | 715.6 MB | 798.0 MB | 109.1 MB |
| 200 | 0.9965 | 0.9964 | 1713 (1663-1976) | 996 (992-1112) | 0.58 / 0.72 ms | 1.02 / 1.24 ms | 774.7 MB | 715.4 MB | 798.0 MB | 108.0 MB |

## Notes

- **RSS and footprint.** RSS counts every page the process has in memory, including clean file pages the OS can drop at any time. Footprint (macOS's `footprint` tool, the number Activity Monitor shows) leaves those out. They differ most for NuclaDB's sq8 index, whose full vectors live in a file and are read back only to rescore the best few candidates.
- **Qdrant's `full_scan_threshold` is set explicitly to 10 (its API-enforced minimum) here.** Its default (10,000 KB) is comfortably above this dataset's raw size (~512000 KB), which means an out-of-the-box comparison at this scale would silently have been exact-search-vs-HNSW, not HNSW-vs-HNSW. Discovered by noticing suspiciously perfect 1.0 recall at every ef on the first run; see the writeup.
- **Qdrant's `indexing_threshold` is set to 1 KB, and its build time runs until every vector is indexed.** Its default (10,000 KB) is also above this dataset's size, so Qdrant never built an HNSW index in earlier runs: its build time was point ingest only (~120ms) and every search was brute force, which is why its recall was 1.0 at every ef. Upserts with wait=true return before indexing, so the harness polls until `indexed_vectors_count` covers every vector.
- **NuclaDB builds through BatchUpsert in batches of 500.** Each batch shares one WAL fsync, and the graph searches for the batch's neighbors on every core before linking them in order (`hnsw.Graph.InsertBatch`).
- **Qdrant is held to one segment** (`default_segment_number: 1`), so both engines search one HNSW graph per query. Its default on this machine is 5 segments, each searched at the requested ef and then merged, which made its ef=10 about five times the search work of NuclaDB's.
- **Both engines are driven over gRPC.** Qdrant's upserts and searches use its official Go client (`github.com/qdrant/go-client`); only collection setup and the index-progress poll use its REST API.
