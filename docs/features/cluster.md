# Multiple machines

Source: [`internal/cluster`](../../internal/cluster),
[`internal/cluster/member`](../../internal/cluster/member)

`nucladbd` has a cluster mode that spreads every tenant over several
servers and keeps more than one copy of each part. Servers talk to each
other over mutual TLS. To set one up, see [Running NuclaDB](../deploy.md).

## The idea

Each tenant is split into shards, and each shard lives on more than one
server. Every vector belongs to exactly one shard, chosen from its id.

- **Writes** go to the server leading the shard. It streams its log to
  the shard's other copies, and by default (`-write-ack=replica`) only
  confirms the write once one of them has it on disk.
- **Searches** go to every shard at once. Each returns its own top 10,
  and the server that took the call merges them into one top 10.
- **Who holds which shard** is agreed with Raft, along with the tenants
  and issued API keys, so servers never disagree about it. A consistent
  hash ring over the live servers picks each shard's copies.
- **When a server stops answering**, the copy that has the most of its
  log takes over each shard it led. If it stays down, its shards are
  copied to other servers.
- **Servers join and leave while running.** The Raft leader copies each
  shard to its new server before handing over leadership or dropping an
  old copy, and holds writes to a shard for the moment leadership moves.

## Measured

A 3-node cluster against one server, SIFT-small (10,000 vectors of 128
numbers, 100 queries), all processes on one machine, from
`bench/cmd/compare-cluster`. Each tenant is split into 4 shards with 2
copies, and writes wait for a replica. Full report:
[`bench/results-cluster.md`](../../bench/results-cluster.md).

| | 1 server | 3-node cluster |
|---|---|---|
| Load 10,000 vectors | 0.42 s | 1.04 s |
| Memory, all processes | 41 MB | 141 MB |

| ef_search | 1 server, searches/s | cluster, searches/s | 1 server, recall | cluster, recall |
|---|---|---|---|---|
| 10 | 9,619 | 2,617 | 92.7% | 97.3% |
| 50 | 7,855 | 2,319 | 99.6% | 100% |
| 200 | 4,212 | 1,697 | 100% | 100% |

The cluster answers 60% to 75% fewer searches per second here: every
search goes to the leader of each of the 4 shards and waits for all of
them, and on one machine the nodes share the same cores. Memory is about
3 times higher because there are 3 processes and 2 copies of everything.
At this size one server is faster. A cluster is for data that doesn't fit
on one machine and for staying up when one fails.

### On separate machines

3 nodes and 1 client on Google Cloud (n2-standard-4, 4 vCPU each), TLS,
8 shards with 2 copies, writes waiting for a replica, 20,000 vectors of
128 numbers. Two rounds per build, measured 2026-12-01 on the
`experiment/perf-targets` branch against `main`. Full report:
[`bench/results-perf-targets.md`](../../bench/results-perf-targets.md).

| | main | branch |
|---|---|---|
| Searches/s, 32 clients | 2,113-2,195 | 3,236-3,256 |
| Search p99, 32 clients | 32-35 ms | 20-21 ms |
| Confirmed writes/s, 12 writers | 717-755 | 844-846 |
| Confirmed writes/s, 48 writers | 1,239-1,268 | 1,700-1,707 |

A node killed with `kill -9` during 60 seconds of writes and restarted
lost nothing: every acknowledged write (29,549 on main, 35,932 on the
branch) read back from all three nodes.

## Tested

`internal/cluster/member`'s tests run real nodes over mutual TLS in one
process:

- Tenants created on one node, written through a second and listed and
  counted through a third; a key issued on one node accepted by another.
- Killing the node that leads a shard: reads carry on, writes are
  confirmed again once another copy leads.
- Eight writers streaming inserts while the busiest node is killed:
  every insert a client saw succeed was readable afterwards, in every
  run. The same test with `-write-ack=leader` lost writes in 2 of 4 runs.
- A node joining and taking over shards, a node leaving, and removing a
  node that was already dead, with no vector lost.

By hand with real `nucladbd` processes over TLS on one machine: 3 nodes,
50 vectors in a new tenant, a node killed, a write confirmed on the
first try after, a fourth node joined, one of the first three removed
with `nucladbd cluster-leave`, and every vector still counted and
searchable.

## Limits

- **The shard count is fixed** when the cluster first starts.
- **A search fails if a shard can't answer**, rather than returning
  results missing that shard.
- **A dead node keeps its Raft vote** until it's removed with
  `cluster-leave`, so with 3 nodes, a second failure before then stops
  changes to the cluster.
- **Keys issued at the same moment** on two nodes: the later one wins.
- **Backups are per server.** `GET /backup` works while the cluster
  serves, but each server's archive holds only the shard copies it has;
  see [Running NuclaDB](../deploy.md#backups).

More detail: [What Raft gave the system, and what it cost](../writeups/04-what-raft-gave-and-cost.md).
