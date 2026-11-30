# Cluster fault tests

These scripts run real `nucladbd` processes as a 3-node cluster over TLS
and break it while a workload writes. After each fault, every write the
cluster confirmed is read back through each server in turn.

- `workload/` is the client side. It loads vectors, measures search
  latency and recall@10 against an exact scan, and writes unique ids
  from several clients. A failed write is retried on the next server
  for up to 30 seconds. Only confirmed ids are recorded, and the
  workload then checks them on every server.
- `local.sh` runs everything on one machine.
- `netns.sh` runs it on one Linux machine with each server in its own
  network namespace, so links between servers can be cut and delayed.
  CI runs it on every push.
- `run.sh` runs it on three Linux servers over SSH.

## On one machine: `local.sh`

```sh
test/cluster/local.sh
```

The three servers listen on loopback, each limited to 2 cores, and
load 5,000 vectors of 128 numbers. Then:

1. `kill -9` one server while writing, and restart it 15 s later.
2. Freeze one server with SIGSTOP for 20 s while writing. To the other
   servers it looks like a node that can't be reached; to itself, the
   world moved on while it was paused.
3. Restart every server in turn while writing.
4. Stop all three, start them again, and read back every write
   confirmed in steps 1 to 3.

During the write phases, the client also looks up already-confirmed,
immutable IDs through every endpoint. A successful response that omits a
confirmed ID fails the test. RPC failures are counted per endpoint. This
probes read-after-write visibility during faults. A final read verifies
every seeded ID and every confirmed write.

To include a steady-state write profile and a stopped-cluster restore:

```sh
PROFILE_SECS=60 RESTORE=1 test/cluster/local.sh
```

The profile runs 12 writers with default durable acknowledgements and
saves per-node Prometheus snapshots as `metrics-{before,after}-*.prom`.
For a stage's mean time during the run, divide the change in its histogram
sum by the change in its count. The restore clock starts before copying
the checkpoint on the local filesystem. It stops after each endpoint is
ready and returns all expected IDs using an issued key from the backup.
Set `N` to increase the seed corpus. Compare the elapsed time and missing
record count with your recovery targets.

A v0.5.4 rehearsal with the profile enabled verified all 11,319
expected records through each endpoint after a full restart and again
after a restore. Retrieval through readiness and issued-key readback
took about nine seconds using a same-filesystem copy. During the kill,
freeze and same-version rolling restart phases, the longest gaps between
write acknowledgements were 3.44 s, 4.89 s and 1.44 s respectively.
The read probes observed zero missing confirmed IDs on successful
requests.

Results: [results-local.md](results-local.md).

**Known limit:** one machine can't show real network delay, packet
loss, or a link cut between two servers that both keep running. All
three servers also share one machine's cores and disk. The latency
numbers here are loopback numbers.

## In network namespaces: `netns.sh`

```sh
test/cluster/netns.sh   # Linux, needs sudo
```

Each server gets its own network namespace and one core, joined by a
bridge. Then, while writing:

1. `kill -9` server 2, and restart it 15 s later.
2. Cut server 1 off from the other two with iptables for 25 s. Clients
   still reach it, as a client on its side of the split would.
3. Add 20 ms of delay on server 1 with `tc netem`, then search and
   write.
4. Stop all three, start them again, and read back every write
   confirmed in steps 1 to 3.

5. Restore the stopped cluster into fresh directories. The timer starts
   before copying the checkpoint locally and stops after readiness and
   readback through every endpoint with an issued API key.

First CI run (GitHub's ubuntu-latest, 4 cores, 2026-11-29), with 0
missing in every step:

| Step | Confirmed writes | Gave up | Longest pause |
|---|---|---|---|
| `kill -9` server 2 | 25,096 (627/s) | 0 | 4.4 s |
| Cut server 1 off for 25 s | 17,637 (441/s) | 0 | 7.1 s |
| 20 ms delay on server 1 | 4,502 (225/s) | 0 | 38 ms |
| Full restart, read back all | 47,235 | | |

Ping between servers went from 0.05 ms to 20 ms with the delay on.
Search recall@10 was 1.000 throughout.

**Known limit:** the three servers still share one machine's cores
and disk, so this shows how the cluster handles cut links and delay,
not how fast three real machines are.

## On three servers: `run.sh`

```sh
PUBLIC="pub0 pub1 pub2" PRIVATE="priv0 priv1 priv2" test/cluster/run.sh
```

`PUBLIC` is how this machine reaches the servers over SSH; `PRIVATE` is
how they reach each other. It needs Ubuntu or similar with `sudo`. It
builds for the servers' architecture, makes cluster certificates and an
API key, and installs everything. The workload runs on server 0. Then:

1. Load and search.
2. `kill -9` server 2 while writing, and restart it 20 s later.
3. Cut server 1 off from the other two with iptables while writing,
   and heal 25 s later.
4. Add 20 ms of delay on server 1 with `tc netem`, then search and
   write.

`fault.sh` adds and removes the faults. Every rule it adds is tagged,
and the script removes them on exit, even after an error. This has not
been run on real servers yet.
