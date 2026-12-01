# TLA+ specs

## ShardLease

`ShardLease.tla` models one shard's read lease and the write path around it (`internal/cluster/member/local.go`):

- Raft holds the shard's leader, epoch and committed writes. Nodes apply topology late, and Raft can fail the shard over at any moment, with no fence on the old leader.
- A Raft-confirmed leader serves reads for `Lease` ticks of its own clock without asking again.
- A node that sees itself lead at a new epoch holds writes for `Wait` ticks.
- A write is four steps, with topology changes possible between any two: admit (the handover wait), apply (the write gate reloads topology), commit (commit-shard at the epoch the node sees then), acknowledge (the wait again, if `AckWait`).
- Followers copy the leader's writes. Raft promotes only a node holding every committed write, unless `PromoteCheck` is off.
- Steps are atomic and ordered, so a read is checked against every write acknowledged before it, including in the same tick.

Invariants: `NoStaleRead` (a read never misses an acknowledged write) and `CommittedOnLeader`.

### Clock assumptions

- Every node's clocks run at 1 or 2 local ticks per real tick: rates differ by at most 2x. That is why `Wait` is twice `Lease` (400 ms against 200 ms in the code).
- A process can stop for any length of time between any two of its steps (GC, SIGSTOP, scheduling). The clocks keep running, and the model covers this by interleaving.
- When a machine sleeps or its VM is paused, the monotonic clock stops too. Go reads `CLOCK_MONOTONIC` on Linux and `mach_absolute_time` on macOS, and neither counts a suspend. The wall clock keeps going, so the code requires a lease to hold on both clocks. The model's `SleepStopsClock` lets any tick skip any node's monotonic clock.
- Not covered: a sleep during which the wall clock is also stepped back.

### Results

| Config | What changes | Result |
|---|---|---|
| `ShardLease.cfg` | nothing: the code as it is | no violation in 300,000 random behaviors up to 40 steps; a full search passed 20M distinct states without finishing |
| `broken/WaitEqualsLease.cfg` | wait = lease | `NoStaleRead` violated, depth 13 |
| `broken/NoWait.cfg` | no handover wait | `NoStaleRead` violated, depth 11 |
| `broken/NoAckWait.cfg` | wait only at admission: leadership moves away and back between admit and commit | `NoStaleRead` violated, depth 12 |
| `broken/NoWallCheck.cfg` | machine sleep, lease checked on the monotonic clock only | `NoStaleRead` violated |
| `broken/NoPromoteCheck.cfg` | promote a node missing committed writes | `CommittedOnLeader` violated, depth 6 |

Bounds: three nodes, three epochs, one write, four real ticks, `Lease = 4`. Leadership checks are one step here, while the code counts the lease from when it sent the check; the model's lease therefore starts later and allows more reads than the code.

### Run

`./check.sh` runs every config: each broken one must fail, and the real one runs in simulation. CI runs it with TLC v1.7.4, pinned by checksum. Locally:

```sh
TLA2TOOLS=path/to/tla2tools.jar ./check.sh
```

The Go side of the same properties: `TestNoStaleReadAfterHandover` and `TestNoStaleReadAfterLeadershipReturns` fail when the handover wait or the acknowledgement wait is removed. `TestLinearizableAcrossUnplannedFailover` runs Porcupine across a promotion with no fence.
