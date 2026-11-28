# NuclaDB vs Qdrant: siftsmall benchmark

Real measurements from running both systems over gRPC on the same machine, same dataset, same recall@10 target — not estimates.

10000 base vectors, 100 queries, dim=128.

## Build

| Backend | Build time | RSS after build | Footprint after build |
|---|---|---|---|
| NuclaDB | 395.839208ms | 40.2 MB | 22.0 MB |
| Qdrant | 817.060958ms | 120.8 MB | 65.0 MB |

## Recall / QPS / memory vs ef

| ef | NuclaDB recall@10 | Qdrant recall@10 | NuclaDB QPS | Qdrant QPS | NuclaDB p50 / p95 | Qdrant p50 / p95 | NuclaDB RSS | Qdrant RSS | NuclaDB footprint | Qdrant footprint |
|---|---|---|---|---|---|---|---|---|---|---|
| 10 | 0.9350 | 0.9290 | 8490 (7819-10008) | 6885 (5021-7600) | 0.11 / 0.21 ms | 0.14 / 0.27 ms | 40.4 MB | 121.9 MB | 22.0 MB | 66.1 MB |
| 20 | 0.9770 | 0.9820 | 8221 (7092-8335) | 7619 (6745-7729) | 0.11 / 0.21 ms | 0.13 / 0.16 ms | 40.4 MB | 121.9 MB | 22.0 MB | 66.1 MB |
| 50 | 0.9960 | 0.9960 | 7155 (6575-7511) | 5697 (5314-5731) | 0.13 / 0.26 ms | 0.16 / 0.27 ms | 40.4 MB | 121.9 MB | 22.0 MB | 66.1 MB |
| 100 | 0.9980 | 1.0000 | 5642 (5428-5920) | 4924 (4586-5289) | 0.17 / 0.27 ms | 0.19 / 0.28 ms | 40.4 MB | 122.0 MB | 22.0 MB | 66.1 MB |
| 200 | 1.0000 | 1.0000 | 4199 (3991-4277) | 4159 (3338-4335) | 0.23 / 0.33 ms | 0.24 / 0.34 ms | 40.4 MB | 122.2 MB | 22.0 MB | 66.1 MB |

## Notes

- **RSS and footprint.** RSS counts every page the process has in memory, including clean file pages the OS can drop at any time. Footprint (macOS's `footprint` tool, the number Activity Monitor shows) leaves those out. They differ most for NuclaDB's sq8 index, whose full vectors live in a file and are read back only to rescore the best few candidates.
- **Qdrant's `full_scan_threshold` is set explicitly to 10 (its API-enforced minimum) here.** Its default (10,000 KB) is comfortably above this dataset's raw size (~5120 KB), which means an out-of-the-box comparison at this scale would silently have been exact-search-vs-HNSW, not HNSW-vs-HNSW. Discovered by noticing suspiciously perfect 1.0 recall at every ef on the first run; see the writeup.
- **Qdrant's `indexing_threshold` is set to 1 KB, and its build time runs until every vector is indexed.** Its default (10,000 KB) is also above this dataset's size, so Qdrant never built an HNSW index in earlier runs: its build time was point ingest only (~120ms) and every search was brute force, which is why its recall was 1.0 at every ef. Upserts with wait=true return before indexing, so the harness polls until `indexed_vectors_count` covers every vector.
- **NuclaDB builds through BatchUpsert in batches of 500.** Each batch shares one WAL fsync, and the graph searches for the batch's neighbors on every core before linking them in order (`hnsw.Graph.InsertBatch`).
- **Qdrant is held to one segment** (`default_segment_number: 1`), so both engines search one HNSW graph per query. Its default on this machine is 5 segments, each searched at the requested ef and then merged, which made its ef=10 about five times the search work of NuclaDB's.
- **Both engines are driven over gRPC.** Qdrant's upserts and searches use its official Go client (`github.com/qdrant/go-client`); only collection setup and the index-progress poll use its REST API.
- At only 10000 vectors, recall for both engines converges close to 1.0 by moderate ef. See `results-sift1m.md` for the 1M-vector run.
