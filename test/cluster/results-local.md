# Cluster fault test: one machine

Run of `test/cluster/local.sh` on 2026-11-29.

## Setup

- Apple M4, 10 cores, 16 GB, macOS. All three servers and the workload
  run on this one machine.
- Each server is limited to 2 cores (`GOMAXPROCS=2`).
- 3 nodes over TLS on loopback, 8 shards, each shard on 2 nodes, writes
  confirmed only after a replica has them (`ack=replica`).
- 5,000 vectors of 128 numbers, cosine distance.
- Writes: 4 clients for 40 s per step, each id unique. A failed write
  is retried on the next server for up to 30 s. Only confirmed ids are
  recorded, and each one is read back through every server.

## Results

| Step | Confirmed writes | Missing | Gave up | Longest pause | p50 | p99 | Max |
|---|---|---|---|---|---|---|---|
| `kill -9` server 2, restart 15 s later | 5,066 (127/s) | 0 | 0 | 3.5 s | 24.4 ms | 44.5 ms | 3.5 s |
| Freeze server 1 with SIGSTOP for 20 s | 4,655 (116/s) | 0 | 0 | 5.1 s | 23.4 ms | 50.2 ms | 10.2 s |
| Rolling restart, one server every 10 s | 5,218 (130/s) | 0 | 0 | 2.2 s | 23.9 ms | 44.6 ms | 2.4 s |
| Stop all three, start again, read back steps 2 to 4 | 14,939 | 0 | | | | | |

After every step all three servers held the same count: 10,066, then
14,721, then 19,939 (5,000 loaded plus 14,939 confirmed).

Longest pause is the longest gap between two confirmed writes across
all clients. Max is the slowest single write, retries included. The
workload gives each attempt 5 s, so the freeze step's 10.2 s max is a
write whose first two attempts timed out while server 1 was frozen and
whose third succeeded.

Search, top 10, recall against an exact scan:

| When | Clients | Recall@10 | QPS | p50 | p95 | p99 |
|---|---|---|---|---|---|---|
| After load | 1 | 1.000 | 1,326 | 690 µs | 1.18 ms | 1.61 ms |
| After load | 4 | 1.000 | 2,169 | 1.66 ms | 3.19 ms | 4.16 ms |
| After the full restart | 4 | 1.000 | 1,964 | 1.82 ms | 3.76 ms | 6.45 ms |

Loading 5,000 vectors took 0.7 s (7,647 vectors/s).

## What earlier runs found

The first runs of this test turned up three bugs, each fixed before
this run:

- Stopping and starting the whole cluster could drop shard copies: a
  node read the cluster state before Raft had replayed it and deleted
  data it still held. 92 of 755 confirmed writes went missing. Fixed in
  fde569d.
- With a shard's only replica down, writes to that shard stopped until
  the node was declared gone (30 s). Moving a shard's leadership could
  also hold writes for several seconds. Fixed in a5b2be1.
- A new replica caught up at about 50 writes a second, because the
  leader flushed the stream per record and the replica paid one fsync
  for each. After `kill -9` the longest pause was 12.4 s. Fixed in
  abbf3cd.

**Known limit:** one machine can't show real network delay, packet
loss, or a cut link between two servers that both keep running.
`netns.sh` covers cut links and delay; see [README.md](README.md). The
servers share cores and one SSD, so these are loopback numbers, not
what three separate machines would see.
