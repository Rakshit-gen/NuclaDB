# NuclaDB vs Qdrant: sift benchmark

Real measurements from running both systems over gRPC on the same machine, same dataset, same recall@10 target — not estimates.

1000000 base vectors, 10000 queries, dim=128.

## Build

| Backend | Build time | RSS after build | Footprint after build |
|---|---|---|---|
| NuclaDB sq8 | 2m2.724322958s | 946.5 MB | 159.4 MB |
| Qdrant int8 | 1m48.962800458s | 1316.7 MB | 637.5 MB |

## Recall / QPS / memory vs ef

| ef | NuclaDB sq8 recall@10 | Qdrant int8 recall@10 | NuclaDB sq8 QPS | Qdrant int8 QPS | NuclaDB sq8 p50 / p95 | Qdrant int8 p50 / p95 | NuclaDB sq8 RSS | Qdrant int8 RSS | NuclaDB sq8 footprint | Qdrant int8 footprint |
|---|---|---|---|---|---|---|---|---|---|---|
| 10 | 0.7213 | 0.9062 | 9326 (9192-9360) | 5358 (5153-5447) | 0.11 / 0.13 ms | 0.18 / 0.23 ms | 436.0 MB | 850.9 MB | 161.5 MB | 243.3 MB |
| 20 | 0.8523 | 0.9062 | 7719 (7680-7752) | 5431 (5382-5447) | 0.13 / 0.15 ms | 0.18 / 0.22 ms | 436.0 MB | 850.4 MB | 161.5 MB | 242.2 MB |
| 50 | 0.9553 | 0.9549 | 5485 (5378-5496) | 4350 (4281-4404) | 0.18 / 0.20 ms | 0.22 / 0.29 ms | 436.0 MB | 850.4 MB | 161.5 MB | 242.2 MB |
| 100 | 0.9864 | 0.9868 | 3577 (3528-3610) | 2700 (2677-2736) | 0.28 / 0.31 ms | 0.37 / 0.45 ms | 436.1 MB | 850.6 MB | 161.5 MB | 242.2 MB |
| 200 | 0.9965 | 0.9965 | 1900 (1893-1907) | 1730 (1717-1743) | 0.53 / 0.57 ms | 0.59 / 0.68 ms | 436.1 MB | 850.6 MB | 161.5 MB | 242.2 MB |

## Notes

- **RSS and footprint.** RSS counts every page the process has in memory, including clean file pages the OS can drop at any time. Footprint (macOS's `footprint` tool, the number Activity Monitor shows) leaves those out. They differ most for NuclaDB's sq8 index, whose full vectors live in a file and are read back only to rescore the best few candidates.
- **Qdrant's `full_scan_threshold` is set explicitly to 10 (its API-enforced minimum) here.** Its default (10,000 KB) is comfortably above this dataset's raw size (~512000 KB), which means an out-of-the-box comparison at this scale would silently have been exact-search-vs-HNSW, not HNSW-vs-HNSW. Discovered by noticing suspiciously perfect 1.0 recall at every ef on the first run; see the writeup.
- **Qdrant's `indexing_threshold` is set to 1 KB, and its build time runs until every vector is indexed.** Its default (10,000 KB) is also above this dataset's size, so Qdrant never built an HNSW index in earlier runs: its build time was point ingest only (~120ms) and every search was brute force, which is why its recall was 1.0 at every ef. Upserts with wait=true return before indexing, so the harness polls until `indexed_vectors_count` covers every vector.
- **NuclaDB sq8 builds through BatchUpsert in batches of 500.** Each batch shares one WAL fsync, and the graph searches for the batch's neighbors on every core before linking them in order (`hnsw.Graph.InsertBatch`).
- **Qdrant is held to one segment** (`default_segment_number: 1`), so both engines search one HNSW graph per query. Its default on this machine is 5 segments, each searched at the requested ef and then merged, which made its ef=10 about five times the search work of NuclaDB's.
- **Both engines are driven over gRPC.** Qdrant's upserts and searches use its official Go client (`github.com/qdrant/go-client`); only collection setup and the index-progress poll use its REST API.
