# Multiple machines

Source: [`internal/cluster`](../../internal/cluster),
[`internal/cluster/member`](../../internal/cluster/member)

`nucladbd` has a cluster mode, for now limited to several processes on
one host: Raft and replication send everything unauthenticated and in the
clear, so both refuse non-loopback addresses until they're secured.

## The idea

One collection is split into shards, and each shard lives on a different
server. Every vector belongs to exactly one shard, chosen from its id with
consistent hashing, so adding a server only moves a small part of the data.

- **Writes** go to the server that owns the shard. It streams its log to a
  replica server, which keeps a copy.
- **Searches** go to every shard at once. Each returns its own top 10, and
  a router merges them into one final top 10.
- **Who owns which shard** is agreed with Raft, so two servers can never
  disagree about it, even during a network split. If a shard's server stops
  answering, its replica is promoted in its place.

## Measured

4 shards against 1 server, same 10,000 vectors, same machine:

| ef_search | 1 server, searches/s | 4 shards, searches/s | 1 server, recall | 4 shards, recall |
|---|---|---|---|---|
| 10 | 7,741 | 4,440 | 91.0% | 97.8% |
| 50 | 5,648 | 3,131 | 99.6% | 99.4% |
| 200 | 2,744 | 1,651 | 99.9% | 99.5% |

Splitting costs 38% to 45% of the searches per second here, because every
search makes extra network hops to all 4 shards. At this size one server is
faster. Sharding pays off when the data no longer fits on one machine.

This comparison was run on an older build than the one in
[Fast similarity search](search.md), so compare the two columns with each
other, not with the numbers on that page.

## The known gap

Replication to the replica is asynchronous: the leader answers OK before
the replica has the write. If the leader dies in that moment, the replica
takes over without that write. The Jepsen-style test
`TestFailoverLinearizability` checks for exactly this and reports whether
it happened, because depending on timing, it can.

## Running it

Start every node with the same peer list. Each entry is
`id=raftAddr,grpcAddr,replicationAddr`:

```
PEERS="a=127.0.0.1:7001,127.0.0.1:9091,127.0.0.1:7101;b=127.0.0.1:7002,127.0.0.1:9092,127.0.0.1:7102;c=127.0.0.1:7003,127.0.0.1:9093,127.0.0.1:7103"
nucladbd -data-dir a -http-addr 127.0.0.1:8081 -cluster-node-id a -cluster-peers "$PEERS"
nucladbd -data-dir b -http-addr 127.0.0.1:8082 -cluster-node-id b -cluster-peers "$PEERS"
nucladbd -data-dir c -http-addr 127.0.0.1:8083 -cluster-node-id c -cluster-peers "$PEERS"
```

`-shards` (default 8) and `-replication-factor` (default 2) set how the
default tenant is split. Any node takes any default-tenant call and sends
it to the shard leaders; shard `N` is kept in a local tenant `shard-N`.
Use at least 3 nodes: Raft needs a majority to fail a shard over.

Checked by `internal/cluster/member`'s test and by hand with three real
processes: 30 vectors written to one node stayed countable and searchable
from the others after killing one of them, a write landed while it
was down, and the restarted node and a full restart of all three kept
every vector.

## What it doesn't do yet

- **One host only**, as above.
- **Membership is fixed.** The peer list is read at start; there's no
  join or leave while running. Shards are assigned once, so no data ever
  has to move, and a rebalance that moved data isn't built.
- **Failover picks the first replica**, not the most caught-up one, since
  the server doesn't report replica progress yet. With the default
  replication factor of 2 there's only one replica to pick.
- **Only the default tenant** is sharded. Creating, deleting or changing
  tenants is refused, and listing vectors isn't available (count, get
  and search are).
- **API keys** must come from `-api-keys` or `NUCLADB_API_KEY`, the same
  on every node. Keys issued through the API live on the node that
  issued them.
- **A search fails if any shard can't answer**, rather than returning
  results missing that shard.

More detail: [What Raft gave the system, and what it cost](../writeups/04-what-raft-gave-and-cost.md).
