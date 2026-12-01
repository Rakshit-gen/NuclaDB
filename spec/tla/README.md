# TLA+ specs

## ShardLease

`ShardLease.tla` models the shard read lease in `internal/cluster/member/local.go`: a shard leader that Raft confirmed may serve reads without asking again for `Lease` ticks of its own clock, and a node that has just become leader holds writes for `Wait` ticks of its own clock. Each node's clock runs at 1 or 2 local ticks per real tick, nodes apply topology changes late and in any order, and Raft can hand the shard over at any moment.

The invariant `NoStaleRead`: a read never misses a write that was acknowledged before the read began.

| Config | Wait | Result |
|---|---|---|
| `ShardLease.cfg` | 2 x Lease (what the code uses: 400 ms against 200 ms) | no error, 413,470 distinct states |
| `ShardLeaseShortWait.cfg` | Lease | `NoStaleRead` violated at depth 10 |
| `ShardLeaseNoWait.cfg` | 0 | `NoStaleRead` violated at depth 8 |

So with clocks that differ in rate by up to 2x, the wait has to be twice the lease; equal is not enough. The short-wait trace: the old leader `a` takes a lease with a slow clock, the shard moves to `b`, whose clock runs twice as fast, `b` writes after its wait, and `a`, which hasn't applied the handover yet, reads under its lease and misses the write. Full TLC output is in [results](results).

Run (needs Java and [tla2tools.jar](https://github.com/tlaplus/tlaplus/releases)):

```sh
java -cp tla2tools.jar tlc2.TLC -workers auto -config ShardLease.cfg ShardLease.tla
```

Limits of the model: one shard, two nodes, three epochs, two writes, seven real ticks. It trusts that Raft's commit-shard round rejects a write from a node that no longer leads at its epoch, and that a new leader holds every acknowledged write; those are covered by the Go tests and the Porcupine checks in `test/jepsen`.
