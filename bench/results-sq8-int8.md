# NuclaDB vs Qdrant: siftsmall benchmark

Real measurements from running both systems over gRPC on the same machine, same dataset, same recall@10 target — not estimates.

10000 base vectors, 100 queries, dim=128.

## Build

| Backend | Build time | RSS after build | Footprint after build |
|---|---|---|---|
| NuclaDB sq8 | 358.782166ms | 41.5 MB | 16.8 MB |
| Qdrant int8 | 894.297709ms | 108.9 MB | 67.1 MB |

## Recall / QPS / memory vs ef

| ef | NuclaDB sq8 recall@10 | Qdrant int8 recall@10 | NuclaDB sq8 QPS | Qdrant int8 QPS | NuclaDB sq8 p50 / p95 | Qdrant int8 p50 / p95 | NuclaDB sq8 RSS | Qdrant int8 RSS | NuclaDB sq8 footprint | Qdrant int8 footprint |
|---|---|---|---|---|---|---|---|---|---|---|
| 10 | 0.9240 | 0.9930 | 8909 (7464-9138) | 7096 (6384-7736) | 0.10 / 0.21 ms | 0.13 / 0.17 ms | 41.6 MB | 115.2 MB | 15.7 MB | 68.2 MB |
| 20 | 0.9780 | 0.9930 | 8347 (7578-8446) | 6868 (6478-7313) | 0.12 / 0.16 ms | 0.14 / 0.18 ms | 41.6 MB | 115.4 MB | 15.7 MB | 68.2 MB |
| 50 | 0.9960 | 0.9960 | 5596 (4641-6015) | 6233 (5447-6453) | 0.17 / 0.32 ms | 0.15 / 0.21 ms | 41.6 MB | 115.4 MB | 15.7 MB | 68.2 MB |
| 100 | 0.9980 | 0.9980 | 3824 (2160-4017) | 5936 (5740-6093) | 0.25 / 0.48 ms | 0.17 / 0.19 ms | 41.7 MB | 115.4 MB | 16.8 MB | 68.2 MB |
| 200 | 1.0000 | 1.0000 | 2679 (2550-2908) | 4398 (4060-4580) | 0.35 / 0.52 ms | 0.23 / 0.26 ms | 41.7 MB | 115.5 MB | 16.8 MB | 68.2 MB |

## Notes

- **RSS and footprint.** RSS counts every page the process has in memory, including clean file pages the OS can drop at any time. Footprint (macOS's `footprint` tool, the number Activity Monitor shows) leaves those out. They differ most for NuclaDB's sq8 index, whose full vectors live in a file and are read back only to rescore the best few candidates.
- **Qdrant's `full_scan_threshold` is set explicitly to 10 (its API-enforced minimum) here.** Its default (10,000 KB) is comfortably above this dataset's raw size (~5120 KB), which means an out-of-the-box comparison at this scale would silently have been exact-search-vs-HNSW, not HNSW-vs-HNSW. Discovered by noticing suspiciously perfect 1.0 recall at every ef on the first run; see the writeup.
- **Qdrant's `indexing_threshold` is set to 1 KB, and its build time runs until every vector is indexed.** Its default (10,000 KB) is also above this dataset's size, so Qdrant never built an HNSW index in earlier runs: its build time was point ingest only (~120ms) and every search was brute force, which is why its recall was 1.0 at every ef. Upserts with wait=true return before indexing, so the harness polls until `indexed_vectors_count` covers every vector.
- **NuclaDB sq8 builds through BatchUpsert in batches of 500.** Each batch shares one WAL fsync, and the graph searches for the batch's neighbors on every core before linking them in order (`hnsw.Graph.InsertBatch`).
- **Qdrant is held to one segment** (`default_segment_number: 1`), so both engines search one HNSW graph per query. Its default on this machine is 5 segments, each searched at the requested ef and then merged, which made its ef=10 about five times the search work of NuclaDB's.
- **Both engines are driven over gRPC.** Qdrant's upserts and searches use its official Go client (`github.com/qdrant/go-client`); only collection setup and the index-progress poll use its REST API.
- At only 10000 vectors, recall for both engines converges close to 1.0 by moderate ef. See `results-sift1m.md` for the 1M-vector run.
