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
- **No online backup.** See [Running NuclaDB](../deploy.md#backups).

More detail: [What Raft gave the system, and what it cost](../writeups/04-what-raft-gave-and-cost.md).
