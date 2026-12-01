# Performance targets: experiment branch results

Branch `experiment/perf-targets`, 2026-12-01. Baseline is `main` after PR #26 (fe34033). Workload logs, validation output and profiles are in [raw/perf-targets-2026-12-01](raw/perf-targets-2026-12-01). The cloud results tables use the [workload output](raw/perf-targets-2026-12-01/gcp2/matrix.txt). Set `METRICS` to an output prefix when running `cloud.sh` to collect optional per-node Prometheus snapshots locally.

## Targets

| Metric | Before | Target | Cloud result | Status |
|---|---:|---:|---:|---|
| Replicated writes | 66/s (laptop) | 500+/s | 846/s at 12 writers, 1,707/s at 48 | **Met** |
| Cluster search | 9,910 QPS (laptop, SIFT-small) | 15,000+ | 3,256 QPS | Not met |
| Cluster p99 at 32 clients | 6.4 ms (laptop) | below 5 ms | 20 ms | Not met |
| Standalone durable writes | 2,837/s | 5,000+/s | | Not started |
| 1M search RSS | 822 MB | below 650 MB | 810.4 MB (standalone VM) | Not met |
| 1M search at 95%+ recall | 3,501 QPS | 6,000+ | 2,064 QPS (standalone VM) | Not met |

The laptop and cloud search numbers measure different things (dataset, CPU, filter), so they can't be compared directly. The cloud numbers are the ones to track from now on.

## Changes on the branch

1. **Leadership check waits for the in-memory apply** (`internal/cluster/raft/node.go`, `fsm.go`). `ConfirmLeadership` used to run a Raft barrier, which waits on log fsyncs on every node. It now runs `VerifyLeader` and waits until the leader has applied an entry from its own term, falling back to the barrier after 50 ms.
2. **Writers on one shard share a Raft commit** (`internal/cluster/member/local.go`). In replica-ack mode, concurrent writes to the same shard wait on one `commit-shard` round instead of one each. The leadership check moved after the write, because the `commit-shard` entry is rejected if the node no longer leads the shard.
3. **AVX2/FMA distance on amd64** (`internal/index/hnsw/distance_amd64.{go,s}`). Chosen at startup from `cpu.X86`; plain Go otherwise. On the GCP Xeon, 128-d L2 takes 10.3 ns against 58.4 ns.
4. **Filtered search skips a redundant check** (`internal/engine/engine.go`). When an `eq`, `in` or `exists` filter produced the candidate list from the index, it isn't checked again on each vector.
5. **Balanced shard leaders** (`internal/cluster/ring/ring.go`, `Placement`). Each shard keeps the owners the ring gives it, but the leader is the owner leading the fewest shards so far. With 8 shards on 3 nodes, leaders go from 3/1/4 to 3/2/3. Reads go to leaders, so this spreads search load.
6. `test/cluster/workload -filter=false` searches without the metadata filter.

## Correctness checks

| Check | Result | File |
|---|---|---|
| `go test -race ./...`, final tree | 23 packages ok | validate-final-race-all.txt |
| Chaos recovery suite (`test/chaos`), final tree, 2 runs | 14 pass, 0 fail | validate-final-chaos-x2.txt |
| Earlier run before changes 3-5: race and chaos x3 | 23 ok, 21 pass | validate-race-all.txt, validate-chaos-x3.txt |
| Leadership check with FSM apply delayed 5 ms, 25 ms, 200 ms | passes; removing the wait makes all 3 fail | confirm_test.go |
| Leadership check on a partitioned leader | fails as it should | confirm_test.go |
| Filtered search matches an exact scan, 7 new filter combinations | passes; skipping every filter makes it fail | filterindex_test.go |
| AVX2 kernels against plain Go, and the fallback path, on the Xeon | passes | avx2-kernel-test-gcp.txt |
| Kill -9 a node during 60 s of writes, restart it, read every acknowledged write back on all 3 nodes | main: 29,549 of 29,549; branch: 35,932 of 35,932 | gcp2/fault.txt |

One gap found: when the code is broken on purpose so a write is acknowledged before its Raft commit, `TestNoReadOfUnconfirmedWrite` catches it, but the Jepsen-style linearizability tests don't.

## Cloud setup

- 3 nodes plus 1 client, Spot n2-standard-4 (4 vCPU, 16 GB), us-central1-a, Ubuntu 24.04, pd-balanced boot disks.
- Cluster: TLS, 8 shards, replication factor 2, `-write-ack replica`.
- Each run starts a fresh cluster, loads 20,000 vectors (128-d), runs 2,000 searches with and without a metadata filter at 1 and 32 clients, then 20 s of writes at 12 and then 48 writers.
- Six builds: main, each change alone (write path = changes 1 and 2), and all together. Two rounds, the second in reverse order. Scripts: `cloud.sh`, `job.sh`.

## Results (2 rounds each)

Search at 32 clients:

| Build | No filter, QPS | p99 | With filter, QPS | vs main |
|---|---:|---:|---:|---:|
| main | 2,113 / 2,195 | 35 / 32 ms | 1,985 / 2,040 | |
| write path | 2,136 / 2,087 | 33 / 33 ms | 1,994 / 1,964 | 0% |
| AVX2 | 2,748 / 2,793 | 25 / 25 ms | 2,535 / 2,465 | +29% |
| filter | 2,122 / 2,097 | 32 / 36 ms | 1,969 / 1,979 | 0% |
| placement | 2,565 / 2,529 | 24 / 27 ms | 2,394 / 2,353 | +18% |
| **all** | **3,256 / 3,236** | **21 / 20 ms** | **2,915 / 2,925** | **+50%** |

Recall@10 was 0.965-0.967 for every build. Single-client search was 625-700 QPS (about 1.4 ms per query) for every build.

Replicated writes:

| Build | 12 writers | 48 writers |
|---|---:|---:|
| main | 755 / 717 | 1,239 / 1,268 |
| write path | 824 / 821 | 1,538 / 1,523 |
| AVX2 | 779 / 777 | 1,517 / 1,504 |
| filter | 760 / 754 | 1,250 / 1,224 |
| placement | 755 / 758 | 1,265 / 1,257 |
| **all** | **846 / 844** | **1,700 / 1,707** |

Zero failed writes in all 24 runs. AVX2 also helps writes, since every insert computes distances while it links the new vector into the graph.

## What to keep

- **Write path, AVX2 and placement**: each gain repeats across both rounds, and recall is unchanged.
- **Filter**: no change in this workload, because its filter matches every loaded vector, so search walks the graph and never reaches the changed path. Kept on the strength of the laptop benchmark with selective filters (benchstat, n=8, recall identical):

| Filter matches | main | branch | Change |
|---|---:|---:|---:|
| 0.1% | 6.09 µs | 4.58 µs | -25% |
| 1% | 56.8 µs | 30.4 µs | -47% |
| 5% | 274 µs | 150 µs | -45% |
| 20%, 50%, no filter | | | no significant change |

## Why search is still far from target

One client gets about 1.4 ms per query on every build, and AVX2 barely changes it, so the time isn't going to distance math. Each search fans out to all 8 shards, and every shard confirms its leadership with Raft before it searches. That puts a network round trip on every shard of every query. This is the next thing to profile and fix.

## Standalone SIFT-1M on Google Cloud

On December 1, 2026, one sequential gRPC client benchmarked each server on
the same n2-standard-4 VM (4 vCPU, 16 GB) with one million 128-dimensional
vectors and 10,000 queries. Each reported throughput is the median of three
query sweeps. The table shows `ef=50`.

| Server | Recall@10 | Queries/s | p95 | Search RSS |
|---|---:|---:|---:|---:|
| NuclaDB main | 95.48% | 1,689 | 0.73 ms | 865.5 MB |
| NuclaDB experiment | 95.51% | 2,064 | 0.59 ms | 810.4 MB |
| Qdrant 1.20.3 (experiment run) | 95.54% | 1,871 | 0.61 ms | 715.0 MB |

The experiment improved NuclaDB throughput by 22% at comparable recall.
The 6,000 QPS and sub-650 MB goals remain open on this VM.

Full sweeps and raw data for [main](raw/perf-targets-2026-12-01/gcp2/sift1m-main.md)
([JSON](raw/perf-targets-2026-12-01/gcp2/sift1m-main.json))
and the [experiment](raw/perf-targets-2026-12-01/gcp2/sift1m-all.md)
([JSON](raw/perf-targets-2026-12-01/gcp2/sift1m-all.json)).

## Laptop note

On the M4 laptop all three nodes share one disk and macOS `F_FULLFSYNC` costs 3.6 ms alone and 10-13 ms when several processes sync at once, so the laptop tops out around 75 replicated writes/s whatever the code does. That's why the write numbers come from separate machines.
