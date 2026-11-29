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

Results: [results-local.md](results-local.md).

**Known limit:** one machine can't show real network delay, packet
loss, or a link cut between two servers that both keep running. All
three servers also share one machine's cores and disk. The latency
numbers here are loopback numbers.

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
