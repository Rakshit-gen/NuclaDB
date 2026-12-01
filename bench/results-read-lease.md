# Shard read lease, search allocations, and a rejected WAL change

Branch `perf/search-wal-memory`, 2026-12-02, Apple M4. Baseline is `main` at 5e9530d. Raw output in [raw/read-lease-2026-12-02](raw/read-lease-2026-12-02).

## Shard read lease (kept)

Every cluster read used to ask the Raft leader to confirm shard leadership: a network round trip and a quorum check on every shard of every query. A successful check now gives the shard leader a 200 ms read lease, timed from when the check was sent. A node that starts leading a shard holds its writes for 400 ms, longer than any lease the previous leader can still hold, so a read under a lease can't miss an acknowledged write. Writes still take the full check.

`bench/cmd/compare-cluster`, SIFT-small, 3 nodes, 4 shards, 2 copies, replica acks, one sequential client:

| ef | main QPS | branch QPS | main p50 | branch p50 | recall@10 |
|---:|---:|---:|---:|---:|---|
| 10 | 1,893 | 2,712 | 0.50 ms | 0.35 ms | 0.972 / 0.975 |
| 20 | 1,820 | 2,504 | 0.51 ms | 0.38 ms | 0.995 / 0.995 |
| 50 | 1,306 | 1,850 | 0.73 ms | 0.52 ms | 1.000 / 1.000 |
| 100 | 1,072 | 1,756 | 0.93 ms | 0.55 ms | 1.000 / 1.000 |
| 200 | 895 | 1,507 | 1.05 ms | 0.63 ms | 1.000 / 1.000 |

Trade-off: right after a shard changes leader, writes to it wait up to 400 ms. The lease assumes the nodes' clocks run at rates within a factor of two of each other.

## Search allocations (kept)

Visited-mark arrays (2.5 bytes per vector, one per concurrent search) now live in anonymous mmaps, off the Go heap, so they no longer count toward the GC goal. Search reads its results straight from the beam heap instead of copying them into an ef-sized slice first.

| `BenchmarkSearch` (benchstat, n=6) | main | branch |
|---|---:|---:|
| time | 13.7 µs | 13.1 µs (no significant change) |
| bytes/op | 1,057 | 160 (-85%) |
| allocs/op | 2 | 1 |

The 1M RSS target (650 MB) is not reachable with the default index: fp32 vectors and layer-0 links alone take 644 MB at M=16.

## Overlapping WAL fsync with graph apply (rejected)

Group commits were split so one group's fsync ran while the previous group applied, with a WAL lock taken before the engine lock. `BenchmarkConcurrentInsert` (n=6): no change at 1 client, -8% at 8 clients, +9% at 32, geomean 0%. On this machine the fsync dominates and the apply is short, and handing off earlier makes smaller groups, so more fsyncs. Not kept.

## Validation

- `go test -race ./...` passed all 23 packages with all three changes; after removing the WAL change, cluster, hnsw, engine, jepsen and cluster tests passed again under race (validate-race.txt).
- Chaos recovery suite, 2 runs: 16 pass, 0 fail (validate-chaos-x2.txt).

## Lease verification

- **TLA+** ([spec/tla/ShardLease.tla](../spec/tla/ShardLease.tla)): clocks running at 1x or 2x, late topology application, handovers at any time. With the write wait at twice the lease (the code's 400 ms against 200 ms) TLC finds no stale read in 413,470 states. With the wait equal to the lease, or no wait, it finds one (depth 10 and 8).
- **Go test** (`TestNoStaleReadAfterHandover`): the old leader takes a lease and stops applying topology, the shard is handed to another node, which takes a write, then the old leader is asked to read. It refuses. With the wait removed, the test fails: the old leader served the value from before the acknowledged write.
- **Porcupine across moves not added:** a planned move fences the old leader and marks the shard as moving, and `servesShard` refuses reads from then on, so no read under a lease happens during a planned move. The lease only matters when a leader is replaced without that fence (failover), which is what the Go test drives.
