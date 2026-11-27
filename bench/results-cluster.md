# One nucladbd vs a 3-node cluster

10000 base vectors, 100 queries, dim=128. Single connection, sequential queries, all processes on one machine.

| Setup | Build time | RSS after build, all processes |
|---|---|---|
| NuclaDB | 415ms | 41.4 MB |
| NuclaDB cluster (3 nodes, 4 shards, rf 2, ack replica) | 1.039s | 141.1 MB |

| ef | one node recall@10 | cluster recall@10 | one node QPS | cluster QPS | one node p50 / p95 | cluster p50 / p95 |
|---|---|---|---|---|---|---|
| 10 | 0.927 | 0.973 | 9619 (7200-9783) | 2617 (2599-2699) | 0.11 / 0.16 ms | 0.36 / 0.55 ms |
| 20 | 0.976 | 0.995 | 9768 (8851-9894) | 2490 (2447-2558) | 0.10 / 0.13 ms | 0.38 / 0.55 ms |
| 50 | 0.996 | 1.000 | 7855 (7631-8200) | 2319 (2213-2371) | 0.12 / 0.15 ms | 0.42 / 0.61 ms |
| 100 | 0.998 | 1.000 | 6054 (6026-6174) | 1997 (1817-2063) | 0.16 / 0.19 ms | 0.49 / 0.66 ms |
| 200 | 1.000 | 1.000 | 4212 (3931-4303) | 1697 (1606-1759) | 0.24 / 0.28 ms | 0.57 / 0.77 ms |

- The cluster is 3 nucladbd processes in cluster mode, each tenant split into 4 shards with 2 copies of each. Writes go in as batches of 500 through one node, which sends each shard leader its part; with replica acks a batch returns once a replica has it on disk too.
- Searches take turns across the nodes. Each search asks every shard's leader and merges their top 10.
- RSS is summed over all processes. With 2 copies of every shard the cluster holds the data 2 times.
- Everything ran on one machine, so the cluster's extra hops are loopback calls, and its nodes share the same cores.
