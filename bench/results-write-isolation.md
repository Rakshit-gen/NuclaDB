# Write-path profiling and tenant isolation

Measured on an arm64 macOS workstation with Go 1.26.11 and two Go CPU slots per server. The baseline was the PR #3 implementation with the new profiling instrumentation enabled.

## Cluster writes

The matched test used 12 clients, three loopback nodes, four shards, two copies per shard, and the default durable replica acknowledgement mode. Both versions started with 2,048 vectors and ran two eight-second trials in reversed order. The table averages the per-run results. Every measured write succeeded.

| Version | Writes/s | p95 | p99 |
|---|---:|---:|---:|
| Instrumented PR #3 | 62.5 | 310 ms | 349 ms |
| Buffered Raft proposals and faster fences | 80.0 | 230 ms | 282 ms |

| Stage | Baseline mean | Optimized mean |
|---|---:|---:|
| Quorum leadership fence | 66.2 ms | 32.6 ms |
| Replica acknowledgement wait | 23.7 ms | 22.8 ms |
| Follower prefix verification | 10.5 ms | 10.6 ms |
| Raft watermark commit, including RPC | 63.7 ms | 56.6 ms |
| Synchronous WAL flush | 10.7 ms | 10.2 ms |

The paired test aggregated WAL flushes across leaders and followers. A second run with role-separated metrics measured 9.7 ms for local syncs and 10.0 ms for follower syncs on the optimized implementation. Each WAL sample represents one flush, which can cover multiple writes. Stage observations overlap across requests and should not be summed as an end-to-end latency estimate.

The fence still verifies the quorum and requires a committed entry from the current term. It skips additional barrier writes only when the intervening entries leave shard topology unchanged. Buffered Raft proposals still wait for the durable application of each commit watermark.

A disposable prototype packing several certified prefixes into one new Raft log entry reached 89.2 writes/s versus 82.3 writes/s in its own comparison. The mean Raft commit stage was 55.6 ms versus 54.8 ms. The recorded mean fence time also varied between the two builds. This sample did not establish a commit-stage improvement sufficient to adopt a new persisted command. The optimized implementation still trails the earlier pre-PR #3 result of approximately 194 writes/s. [Earlier benchmark](results-audit-followup.md)

A later trial grouped concurrent prefixes only when shard, leader, epoch,
and replica matched, using the existing Raft command. On the same local
12-client workload, matched runs averaged 78.8 writes/s and 292 ms p99
before grouping, and 79.8 writes/s and 309 ms p99 after grouping. The
individual trials disagreed on the latency direction. All writes
succeeded. The candidate was dropped.

## Tenant isolation

Two repeat runs used the same 23,000-vector, three-tenant workload as the earlier audit. The light tenant had one worker scheduled at 50 queries/sec. Each eight-second contention phase started 40 expensive hybrid-search workers and two ingestion or deletion workers. The new limit leaves CPU scheduling capacity available to light requests by bounding concurrent expensive searches.

| Two-heavy-tenant phase | Light completions | Light p99 | Heavy completions | Peak server RSS |
|---|---:|---:|---:|---:|
| PR #3 baseline | 98 | 260 ms | 2,147 | 85.1 MiB |
| Reserved capacity, run 1 | 400 | 14.0 ms | 914 | 76.9 MiB |
| Reserved capacity, run 2 | 400 | 13.7 ms | 924 | 76.9 MiB |

Both repeats met the provisional 15 ms local target. There were zero request errors in the repeat runs. Light p99 was 5.2–7.2 ms with one heavy tenant. Reserving capacity reduced heavy completions under the two-tenant workload by about 57%.

## High-availability evidence

Independent-machine partition, reconfiguration, and deployment-scale restore tests remain pending access to dedicated Linux hosts and the actual backup transport.

## v0.5.4 write profile

Run `PROFILE_SECS=25 test/cluster/local.sh` to reproduce this workload.
Three TLS processes shared one macOS host, each with two Go CPU slots.
The test used the default eight shards, two copies per shard, 5,000
seed records and 12 gRPC writers. It observed 1,932 acknowledged writes
(77 writes/s), zero retries, p95 of 235 ms and p99 of 278 ms. Every
endpoint returned each acknowledged record. This workload differs from
the four-shard matched comparison above.

| Stage | Mean |
|---|---:|
| Raft watermark commit | 56.86 ms |
| Quorum leadership fence | 33.31 ms |
| Replica acknowledgement wait | 20.29 ms |
| Follower prefix verification | 14.01 ms |
| Local WAL flush | 10.19 ms |
| Follower WAL flush | 9.84 ms |

Means use per-stage histogram counter deltas across all three processes.
WAL flushes can cover multiple writes. Raft commit remained the largest
measured stage. This run is a baseline for testing optimizations.

A separate paired experiment reduced the member's Raft commit timeout
from 50 ms to 10 ms. Both builds used four shards, two copies, 2,048
seed records and 12 REST writers. Each pair ran for 15 seconds per build
with the order reversed in the second pair.

| Pair | 50 ms writes/s | 10 ms writes/s | 50 ms p99 | 10 ms p99 |
|---|---:|---:|---:|---:|
| 1 | 85.17 | 60.86 | 271.95 ms | 466.71 ms |
| 2 | 71.45 | 69.76 | 319.88 ms | 325.73 ms |

Every measured write succeeded. The candidate regressed in both pairs
and was discarded.

## Routing-state lookups

Shard leadership checks and commit RPC routing now read only the needed
fields from Raft state. A single-tenant follower-prefix request also
looks up the requested tenant directly. These paths use the same
leadership, epoch, assignment and durable-prefix checks.

```sh
go test ./internal/cluster/raft -run '^$' -bench '^BenchmarkShardServing$' -benchmem
```

The Apple M4 microbenchmark used eight shards and populated the committed
prefix for each tenant on each shard. It measures the local serving
check after the quorum fence has completed.

| Tenants | Snapshot per check | Point lookup per check | Snapshot bytes/op | Point lookup bytes/op |
|---:|---:|---:|---:|---:|
| 1 | 2.62 µs | 12.85 ns | 4,336 | 0 |
| 128 | 27.85 µs | 12.92 ns | 108,248 | 0 |
| 1,024 | 288.59 µs | 13.30 ns | 894,123 | 0 |

Two 15-second pairs used 12 REST clients, four shards, two copies per
shard, 2,048 seed records and durable replica acknowledgements on a
single host. The candidate ran second in pair 1 and first in pair 2.

| Pair | Baseline writes/s | Candidate writes/s | Baseline p99 | Candidate p99 |
|---|---:|---:|---:|---:|
| 1 | 71.60 | 73.60 | 401.97 ms | 610.44 ms |
| 2 | 100.49 | 118.16 | 266.93 ms | 239.08 ms |

All measured writes succeeded. Throughput rose in both pairs, but
run-to-run variation was large and p99 moved in opposite directions.
The local lookup benchmark establishes the allocation reduction. A
stable end-to-end latency benefit remains unverified.
