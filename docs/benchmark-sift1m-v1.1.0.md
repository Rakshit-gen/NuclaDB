# NuclaDB v1.1.0 vs Qdrant v1.20.3 on SIFT-1M

> **These NuclaDB numbers did not reproduce.** A rerun on December 14, 2026 with the same command, binaries and Mac measured NuclaDB at 5,666 QPS and Qdrant at 2,420 QPS at efSearch 50, with recall within 0.1 points of this run. A NuclaDB snapshot landed during the search phase here, but that doesn't explain the whole gap. The rest was most likely load on the host, which this run didn't record. [PR #36](https://github.com/Rakshit-gen/NuclaDB/pull/36) has the full comparison and the harness changes. The results below are unchanged.

How many sequential top-10 vector searches can each server answer per second at a given recall? SIFT-1M provides one million 128-dimensional vectors, 10,000 queries and reference nearest neighbors. Comparing recall alongside speed shows how much search quality each engine delivers at a given rate.

## Results

At the 95% recall@10 target, NuclaDB served **1,442 QPS** at 95.48% recall and Qdrant served **2,591 QPS** at 95.39% recall. Qdrant delivered 1.80× the median throughput, with p95 latency of 0.616 ms versus 1.302 ms for NuclaDB.

The table shows the fastest measured setting for each engine that met the recall target.

| Minimum recall@10 | NuclaDB QPS (observed recall) | Qdrant QPS (observed recall) |
|---:|---:|---:|
| 95% | 1,442 (95.48%) | 2,591 (95.39%) |
| 98% | 792 (99.66%) | 1,723 (98.69%) |
| 99% | 792 (99.66%) | 1,135 (99.66%) |

| efSearch | NuclaDB recall@10 | NuclaDB QPS (min–max) | NuclaDB p95 | Qdrant recall@10 | Qdrant QPS (min–max) | Qdrant p95 |
|---:|---:|---:|---:|---:|---:|---:|
| 10 | 72.24% | 1,566 (683–1,963) | 1.895 ms | 72.23% | 4,938 (4,091–5,573) | 0.319 ms |
| 20 | 85.21% | 1,960 (1,356–2,184) | 1.219 ms | 85.12% | 4,438 (4,303–4,551) | 0.319 ms |
| 50 | 95.48% | 1,442 (1,313–1,576) | 1.302 ms | 95.39% | 2,591 (2,216–2,785) | 0.616 ms |
| 100 | 98.62% | 703 (541–1,228) | 3.247 ms | 98.69% | 1,723 (1,668–1,915) | 0.817 ms |
| 200 | 99.66% | 792 (607–1,053) | 2.343 ms | 99.66% | 1,135 (1,061–1,161) | 1.313 ms |

| Server | Build to search-ready | RSS after build | RSS after efSearch 50 |
|---|---:|---:|---:|
| NuclaDB | 247.5 s | 788.9 MB | 763.9 MB |
| Qdrant | 446.5 s | 846.7 MB | 632.5 MB |

[Pass-level JSON](../bench/raw/sift1m-v1.1.0-qdrant-v1.20.3.json) includes per-pass QPS, p50/p95/p99, RSS and build time. Timing fields in the JSON are in nanoseconds. Machine-specific paths in the command arguments were replaced with placeholders.

Qdrant led at every tested recall target in this run. NuclaDB reached search-ready 199.0 seconds sooner. NuclaDB’s pass rates were more variable, and the engines ran in a fixed order on a shared host. These results describe one build and query sweep per engine.

## Method

- One standalone server at a time, with the Go benchmark client on the same machine. Searches used one gRPC connection and one request in flight. NuclaDB ran first.
- Both servers used full-precision vectors, Euclidean distance, one populated HNSW graph, M=16 and efConstruction=200. The benchmark set NuclaDB's GOMAXPROCS and Qdrant's maximum indexing threads to four. Qdrant's segment and indexing settings were tuned for one populated graph and verified by the harness.
- The harness swept efSearch 10, 20, 50, 100 and 200. Each setting used one warm-up pass and five measured passes of 10,000 queries. Recall@10 is mean overlap with the reference top ten in the first measured pass. QPS is the median across passes, with min–max shown. Latency percentiles pool the 50,000 measured queries at each setting.
- Build time runs from the start of bulk ingest until the backend is ready for indexed search, including Qdrant’s background indexing and segment merges. RSS is a point-in-time server process measurement. All passes for each engine reused one index build. The NuclaDB server logged a snapshot during its benchmark phase. The harness did not isolate snapshot I/O from the timing.

This measures warm, unfiltered, single-client search on one host. The rates apply to that workload. Concurrent capacity, filtered queries, mixed workloads and durability comparisons require separate measurements.

## Hardware and software

Measured December 11, 2026 on an Apple M4 Mac (Mac16,12, 4 performance and 6 efficiency cores, 16 GB unified memory, local APFS SSD), running macOS 27.2.1 (26B131). Both servers and the benchmark client ran natively on arm64. Go 1.26.11 built NuclaDB and the comparator.

## Reproduce on Apple Silicon

Run the commands with Go 1.26.11 in a POSIX shell and keep local TCP ports 19200–19202 free. The dataset can also be placed in `bench/data/sift` before running the checksum step.

```sh
set -e
git clone https://github.com/Rakshit-gen/NuclaDB.git
cd NuclaDB
git checkout --detach ef601744b8c955e2af12292abf63e41475c85d41
work="$(mktemp -d)"
go build -o "$work/nucladbd" ./cmd/nucladbd
go build -o "$work/compare" ./bench/cmd/compare

mkdir -p bench/data
if [ ! -f bench/data/sift/sift_base.fvecs ]; then
  curl -fL ftp://ftp.irisa.fr/local/texmex/corpus/sift.tar.gz -o "$work/sift.tar.gz"
  tar -xzf "$work/sift.tar.gz" -C bench/data
fi
(cd bench && awk '$2 ~ /^data\/sift\// { print }' sift.sha256 | shasum -a 256 -c)

curl -fL https://github.com/qdrant/qdrant/releases/download/v1.20.3/qdrant-aarch64-apple-darwin.tar.gz \
  -o "$work/qdrant.tar.gz"
(cd "$work" && printf '%s  %s\n' \
  aa68b0cfeb32a042b12af06de72f30c550e3407c851156693b0edd64b9db9729 qdrant.tar.gz | shasum -a 256 -c)
tar -xzf "$work/qdrant.tar.gz" -C "$work"
"$work/qdrant" --version

dataset="$PWD/bench/data/sift"
(cd "$work" && ./compare -nucladbd "$work/nucladbd" -qdrant "$work/qdrant" \
  -data "$dataset" -threads 4 -iterations 5 -out result.md -raw result.json)
printf '%s\n' "$work"
```

[SIFT-1M corpus and reference format](http://corpus-texmex.irisa.fr/) · [Qdrant v1.20.3 release](https://github.com/qdrant/qdrant/releases/tag/v1.20.3)
