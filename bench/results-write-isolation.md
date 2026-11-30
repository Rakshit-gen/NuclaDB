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
