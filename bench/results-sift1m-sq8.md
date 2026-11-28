# NuclaDB vs Qdrant: sift benchmark

Real measurements from running both systems over gRPC on the same machine, same dataset, same recall@10 target — not estimates.

1000000 base vectors, 10000 queries, dim=128.

## Build

| Backend | Build time | RSS after build | Footprint after build |
|---|---|---|---|
| NuclaDB sq8 | 2m4.906130458s | 950.5 MB | 163.6 MB |
| Qdrant | 4m2.862094916s | 2057.3 MB | 364.9 MB |

## Recall / QPS / memory vs ef

| ef | NuclaDB sq8 recall@10 | Qdrant recall@10 | NuclaDB sq8 QPS | Qdrant QPS | NuclaDB sq8 p50 / p95 | Qdrant p50 / p95 | NuclaDB sq8 RSS | Qdrant RSS | NuclaDB sq8 footprint | Qdrant footprint |
|---|---|---|---|---|---|---|---|---|---|---|
| 10 | 0.7224 | 0.7223 | 8490 (5479-9299) | 5326 (5280-5598) | 0.11 / 0.23 ms | 0.18 / 0.23 ms | 439.9 MB | 718.9 MB | 164.6 MB | 110.1 MB |
| 20 | 0.8523 | 0.8514 | 7229 (6515-7583) | 4124 (4108-4247) | 0.13 / 0.19 ms | 0.24 / 0.30 ms | 439.9 MB | 718.3 MB | 164.6 MB | 109.1 MB |
| 50 | 0.9554 | 0.9544 | 5143 (3568-5313) | 2414 (2409-2451) | 0.19 / 0.35 ms | 0.42 / 0.50 ms | 440.0 MB | 718.1 MB | 164.6 MB | 109.1 MB |
| 100 | 0.9862 | 0.9864 | 3430 (3336-3475) | 1630 (1623-1639) | 0.28 / 0.35 ms | 0.63 / 0.74 ms | 439.9 MB | 718.2 MB | 164.6 MB | 109.1 MB |
| 200 | 0.9964 | 0.9964 | 1845 (1778-1890) | 1008 (996-1119) | 0.53 / 0.65 ms | 1.00 / 1.23 ms | 423.8 MB | 718.2 MB | 154.1 MB | 109.1 MB |

## Notes

- **RSS and footprint.** RSS counts every page the process has in memory, including clean file pages the OS can drop at any time. Footprint (macOS's `footprint` tool, the number Activity Monitor shows) leaves those out. They differ most for NuclaDB's sq8 index, whose full vectors live in a file and are read back only to rescore the best few candidates.
- **Qdrant's `full_scan_threshold` is set explicitly to 10 (its API-enforced minimum) here.** Its default (10,000 KB) is comfortably above this dataset's raw size (~512000 KB), which means an out-of-the-box comparison at this scale would silently have been exact-search-vs-HNSW, not HNSW-vs-HNSW. Discovered by noticing suspiciously perfect 1.0 recall at every ef on the first run; see the writeup.
- **Qdrant's `indexing_threshold` is set to 1 KB, and its build time runs until every vector is indexed.** Its default (10,000 KB) is also above this dataset's size, so Qdrant never built an HNSW index in earlier runs: its build time was point ingest only (~120ms) and every search was brute force, which is why its recall was 1.0 at every ef. Upserts with wait=true return before indexing, so the harness polls until `indexed_vectors_count` covers every vector.
- **NuclaDB sq8 builds through BatchUpsert in batches of 500.** Each batch shares one WAL fsync, and the graph searches for the batch's neighbors on every core before linking them in order (`hnsw.Graph.InsertBatch`).
- **Qdrant is held to one segment** (`default_segment_number: 1`), so both engines search one HNSW graph per query. Its default on this machine is 5 segments, each searched at the requested ef and then merged, which made its ef=10 about five times the search work of NuclaDB's.
- **Both engines are driven over gRPC.** Qdrant's upserts and searches use its official Go client (`github.com/qdrant/go-client`); only collection setup and the index-progress poll use its REST API.
