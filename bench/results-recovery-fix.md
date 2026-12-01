# Parallel HNSW recovery fix and follow-up measurements

Apple M4, 10 cores, macOS, local SSD, 2026-12-01. Baseline is v1.0.0 (6a08a1c). The baseline was built from a worktree, and both trees ran the same benchmark files, alternating per round.

## The crash

v1.0.0 aborted with `fatal error: concurrent map read and map write` in `Graph.setLinks`, called from `addLinks` in `insertChunk`'s parallel back-link step. Two paths left a node listed on an upper layer it didn't have:

- an upsert that drew a lower level than the node's old one,
- the entry-point fallback after every reachable node was deleted, which moved the entry to a node below `maxLevel`.

The next parallel batch back-linked into that missing layer, and `setLinks` grew the shared `upper` map from several goroutines. Live `BatchUpsert` traffic hit it too, not only WAL replay.

The fix keeps a node's old layers on upsert and gives a new entry point every layer up to `maxLevel`. `insertChunk` grows any missing layer serially before its parallel step. `EndRestore` repairs the entry point of v1.0.0 snapshots. The parallel stages are unchanged and now only read the map.

## Recovery gate (`test/chaos/recovery_test.go`)

The test runs 8 writers: batches of new ids, upserts, deletes and metadata updates, with snapshots every 300 ms. It sends SIGKILL mid-write and restarts at GOMAXPROCS 1, 4, 8 and 16. After each restart it checks every acknowledged vector, id and metadata value, plus self-search through the index.

| Daemon | Runs | Verified restarts | Result |
|---|---:|---:|---|
| v1.0.0 | 2 | 11 in the kept log | Crashed in both runs: GOMAXPROCS 4 and 8 in one, 4 and 16 in the other |
| v1.0.0, race build | 1 | 5 | DATA RACE in `setLinks`, exit within 3-7 s at GOMAXPROCS 4, 8, 16 |
| fixed | 18 | 288 | 0 acknowledged writes lost, 0 self-search misses |
| fixed, race build | 5 | 60 | No race, 0 lost |

Regression tests in `internal/index/hnsw/replay_race_test.go` cover mixed writes followed by a parallel batch, and a restored broken snapshot. Each one reports a data race under `-race` when its guard is removed.

## Benchmarks against v1.0.0

`go test -bench` medians. A difference is reported only at p < 0.05.

| Path | v1.0.0 | Branch | Change |
|---|---:|---:|---|
| Durable inserts, 8 clients | 884 writes/s | 1,090 writes/s | +23% (p=0.000, n=12) |
| Durable inserts, 32 clients | 1,863 writes/s | 2,837 writes/s | +52% (p=0.000, n=12) |
| Durable inserts, 1 client | 268 writes/s | 242 writes/s | not significant, same code path |
| HNSW search, SIFT-small ef 10-200 | | | not significant; allocs and B/op identical |
| Filtered search, 0.1-50% selectivity | | | not significant; recall identical |

Profiling evidence for the insert change: with temporary timers around the commit, each group commit spent 3.2 ms in fsync and 4.5 ms applying to the graph at 32 clients. At 8 clients the split was 2.9 ms against 1.7 ms. Groups of 4 to 15 inserts fell under the old parallel threshold of 2×GOMAXPROCS, so they were inserted one at a time. The threshold is now 4.

Tried and reverted: calling the distance functions directly in the build and exact-scan paths. It made no measurable difference.

## Cluster reads

A shard's reads used to take its gate exclusively, so they ran one at a time. Each read also made its own leadership round trip to the Raft leader. Reads now share the gate with each other but never with an in-flight write. Concurrent requests share a leadership check that started after they arrived. The existing member tests (`TestNoReadOfUnconfirmedWrite`, `TestNoConfirmedWriteLostOnKill`) and new gate tests pass under `-race`.

Measuring this turned up two more problems, present in v1.0.0 as well:

- **Port exhaustion.** Every leadership check opened a new TCP connection to the Raft leader (with TLS, a full handshake). A busy node left thousands of sockets in TIME_WAIT and reads started failing with `dial ...: can't assign requested address`. Read-only requests between nodes (leadership checks, replica progress) now reuse connections and resend once on a new connection if a reused one was closed. Requests that change state still open a new connection each time, so a broken connection never leaves a write ambiguous.
- **Rejected searches under modest load.** A node counts every shard search against its tenant's 32 local slots, and a node holding two shards takes two slots per client search. At 16 to 32 clients, v1.0.0 refused searches with `too many concurrent searches`. A local search now waits up to one second for a slot, like the expensive-search queue. Routed searches are still refused at once.

`compare-cluster`: 3 nodes, 4 shards, replication factor 2, `-write-ack replica`, SIFT-small (10K x 128), ef 50, top 10, GOMAXPROCS 2 for every process, 6-8 s closed-loop runs. The v1.0.0 range covers 6 runs at 1 and 8 clients and 4 runs at 16 and 32 clients. The branch numbers come from 2 runs of the final build.

| Clients | v1.0.0 QPS | v1.0.0 errors | Branch QPS | Branch errors | Branch p99 |
|---:|---:|---|---:|---|---:|
| 1 | 2,190-2,730 | none | 2,954-3,286 | none | 0.6-0.8 ms |
| 8 | 3,345-3,973 | none | 6,935-7,469 | none | 2.4-2.5 ms |
| 16 | 2,258-3,747 | 2 of 4 runs (port exhaustion) | 8,331-9,281 | none | 3.7-4.1 ms |
| 32 | 1-2,465 | every run (port exhaustion, refused searches) | 9,848-9,910 | none | 6.0-6.4 ms |

Sequential recall@10 is unchanged (1.000 at ef 50 on both).

## Remaining limitations

- Single-client cluster latency still includes one leadership round trip per shard per read (about 0.3 ms on loopback). Removing it would need leader leases, which weaken the guarantee under clock faults, so it was left as is.
- WAL group commit still holds the engine lock through fsync and apply. Overlapping the two needs snapshot rotation to use an applied-offset instead of the file size. Getting that wrong loses acknowledged writes, so it was not attempted.
- Filtered search already chooses between an exact scan and a cost-capped walk by indexed cardinality. On uniform 64-d data, the filtered paths had recall 0.82-1.00 against an unfiltered 0.68 at ef=64. No change was made.
- Not addressed: per-tenant work budgets, SQ8/PQ rerank tuning, maintenance-budgeted compaction, REST allocation. All measurements come from one host.
