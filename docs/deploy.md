# Running NuclaDB

How to run `nucladbd` on one machine or as a cluster, and how to look
after it. Every flag is listed by `nucladbd -h`.

Install the binaries for a release (Linux and macOS, amd64 and arm64)
with `curl -fsSL https://raw.githubusercontent.com/Rakshit-gen/NuclaDB/v0.5.4/install.sh | NUCLADB_VERSION=v0.5.4 sh`
(swap in the tag you want), or download them from the GitHub releases page. `nucladbd version`
prints the version.

## One server

```
NUCLADB_API_KEY=$(openssl rand -hex 32) \
nucladbd -data-dir /var/lib/nucladb \
  -grpc-addr 0.0.0.0:9090 -http-addr 0.0.0.0:8080 \
  -tls-cert server.pem -tls-key server-key.pem \
  -dim 768 -metric cosine
```

- **Data.** Everything lives in `-data-dir`: one directory per tenant
  with its write-ahead log and snapshot. Put it on a disk that outlives
  the machine or container. Every write is on disk (fsync) before the
  server answers it, unless the tenant was created with `fsync=interval`
  (see [faster single writes](features/durability.md#faster-single-writes)).
- **Keys.** `NUCLADB_API_KEY` is an admin key. For more than one key,
  write them to a file and pass `-api-keys` (see
  [API keys](features/api.md)). Without any key the server only listens
  on loopback, unless you pass `-allow-unauthenticated`.
- **TLS.** `-tls-cert` and `-tls-key` serve gRPC and REST over TLS.
  Without them, keys travel in the clear, so put the server behind
  something that terminates TLS.
- **Health.** Use `GET /livez` for process liveness and `GET /readyz` for
  startup and cluster routing readiness. Readiness opens the default
  tenant (local default shard copies in cluster mode). Readiness and
  `/healthz` return 503 for known damaged tenants. A newly opened tenant can reveal damage
  later. The gRPC port serves the standard process health service.
- **Metrics.** `GET /metrics` on the REST port, in Prometheus format,
  admin key required when keys are on. A cluster node adds
  `nucladb_cluster_raft_leader`, `nucladb_cluster_nodes`,
  `nucladb_cluster_shards_led`, and
  `nucladb_cluster_replica_lag_records` per shard it leads: writes no
  replica has confirmed yet. Lag that keeps growing means a replica has
  fallen behind or lost its connection.
  `nucladb_write_stage_seconds` records local and follower WAL flushes separately,
  leadership checks, replica waits, follower-prefix checks, and Raft
  watermark commits. WAL observations count individual flushes on
  leaders and followers, and leadership checks also cover reads.
  These stages overlap across concurrent requests.
- **Stopping.** SIGTERM or SIGINT finishes in-flight calls and writes a
  final snapshot, so the next start doesn't replay the log.

Docker: `docker compose up` runs the same thing from the repo's
`Dockerfile`, with data in a volume.

## A cluster

A cluster spreads every tenant over several servers and keeps a second
copy of each part, so it survives losing a server. Use at least 3
servers: changes to the cluster need a majority of them.

### 1. Certificates

The servers talk to each other over mutual TLS, so each needs a
certificate from a cluster CA:

```
nucladbd cluster-certs -dir certs -name n0 -hosts 10.0.0.10,n0.internal
nucladbd cluster-certs -dir certs -name n1 -hosts 10.0.0.11,n1.internal
nucladbd cluster-certs -dir certs -name n2 -hosts 10.0.0.12,n2.internal
```

The first run creates `certs/ca.pem` and `certs/ca-key.pem`. Give each
server `ca.pem` and its own pair, and keep `ca-key.pem` somewhere safe and
off the servers: whoever has it can join the cluster. List every address
other servers and clients use to reach that server in `-hosts`.

Without certificates, cluster mode refuses any address that isn't
loopback, which is only useful for trying it out on one machine.

Node certificates last 365 days unless `-days` says otherwise. A server
won't start on an expired certificate. It logs a warning once a
certificate has less than 30 days left. To renew, run `cluster-certs`
again for that node and write the new pair over the old files. The
server picks them up within a second, without a restart. If the new
files don't load, it keeps the old certificate and logs why. There is
no certificate revocation: to shut out a node whose key leaked, make a
new CA and reissue every other node's certificate from it.

### 2. Start

Each server gets the same peer list, `id=raft,grpc,replication` per
server:

```
PEERS="n0=10.0.0.10:7000,10.0.0.10:9090,10.0.0.10:7100;n1=10.0.0.11:7000,10.0.0.11:9090,10.0.0.11:7100;n2=10.0.0.12:7000,10.0.0.12:9090,10.0.0.12:7100"

nucladbd -data-dir /var/lib/nucladb -http-addr 0.0.0.0:8080 \
  -cluster-node-id n0 -cluster-peers "$PEERS" \
  -cluster-cert certs/n0.pem -cluster-key certs/n0-key.pem -cluster-ca certs/ca.pem \
  -dim 768 -metric cosine
```

Start the other two the same way, with their own id and certificate.
Every server needs the same API keys (`-api-keys` or
`NUCLADB_API_KEY`); keys issued through the API afterwards reach every
server by themselves.

Settings fixed when the cluster first starts:

| Flag | Default | Meaning |
|---|---|---|
| `-shards` | 8 | parts each tenant is split into; more shards spread load over more servers later |
| `-replication-factor` | 2 | copies of each shard |

`-write-ack` (default `replica`) can differ per start. With `replica` a
write is confirmed once a second server has it on disk, so losing one
server loses nothing that was confirmed. With `leader` writes are
faster but a server that dies can take its last writes with it.

### 3. Clients

Clients talk to any server, over TLS with the node's certificate; trust
`ca.pem`, or put a load balancer in front. They need an API key, not a
certificate. Every server answers every call by passing it to the
servers that hold the data.

### Adding a server

Give it a certificate, then start it with `-cluster-join` instead of a
peer list, pointing at the replication address of any running server:

```
nucladbd -data-dir /var/lib/nucladb -http-addr 0.0.0.0:8080 \
  -grpc-addr 10.0.0.13:9090 -cluster-raft-addr 10.0.0.13:7000 -cluster-repl-addr 10.0.0.13:7100 \
  -cluster-node-id n3 -cluster-join 10.0.0.10:7100,10.0.0.11:7100 \
  -cluster-cert certs/n3.pem -cluster-key certs/n3-key.pem -cluster-ca certs/ca.pem \
  -dim 768 -metric cosine
```

The cluster copies some shards to it, then moves their leadership over.
Writes to a shard pause for a moment while it changes hands.

### Removing a server

```
nucladbd cluster-leave -node n1 -addr 10.0.0.10:7100 \
  -cluster-cert certs/n0.pem -cluster-key certs/n0-key.pem -cluster-ca certs/ca.pem
```

Its shards are copied to the other servers first. Stop it once it logs
`has left the cluster and can be stopped`.

### When a server dies

Reads and writes carry on. After 3 missed health checks (about 3
seconds) another copy takes over the shards it led; after 30 seconds
down its shards are copied to the remaining servers so
there are two copies again. If it comes back, it catches up and takes
its share back.

While a shard changes leader, writes can return `Unavailable`. The
router can retry a request that was rejected before storage. If a shard
may have applied a write, the router returns the error without replaying
it. Read back the affected IDs and use conditional upserts to reconcile
them without overwriting a more recent update.

A failed cluster batch keeps its error status and reports counts for
`confirmed` (acknowledged by the shard), `not_started` (rejected before
storage), and `unknown`. Read the gRPC `google.rpc.ErrorInfo` detail with
reason `BATCH_UPSERT_INCOMPLETE` and domain `nucladb`, or the REST error
body's `batch_outcome` object. When the index lists fit in the error,
`confirmed_indices` and `not_started_indices` are comma-separated
zero-based indices and inclusive ranges into the original batch, such as
`0,2-4`. The remaining items have unknown outcomes. If those fields are
absent, only the counts are available. A batch that may already have
changed data returns a conflict instead of a retryable rate-limit error.

If it isn't coming back, remove it with `cluster-leave` as above. Until
then it still counts toward the majority the cluster needs, so with 3
servers a second failure would stop changes to the cluster.

### Restarting and upgrading

For same-version restarts, restart one server at a time. Wait for its
`/readyz` to succeed and verify the expected data before restarting the
next one. For version changes, follow the release's upgrade instructions.
Upgrades that introduce persisted Raft commands require a stopped cluster
and a pre-upgrade checkpoint for rollback.

## Backups

`GET /backup` on the REST port streams a tar of every tenant while the
server keeps serving (admin key required when keys are on):

```
curl -H "Authorization: Bearer $NUCLADB_API_KEY" http://10.0.0.10:8080/backup -o backup.tar
```

Each tenant is snapshotted as the archive reaches it, so the archive
holds every write confirmed before that point. To restore, extract it
into an empty directory and start a server with that `-data-dir`:

```
mkdir /var/lib/nucladb && tar xf backup.tar -C /var/lib/nucladb
```

The archive's `backup-manifest.json` records each tenant's snapshot
sequence and whether the local issued-key store is included. Preserve any
externally configured keys, certificates, and service settings separately.
Treat archives as sensitive. A complete corrupt WAL record now blocks
tenant recovery, with the damaged offset in the error. An incomplete
trailing frame may still be discarded after a crash.

### Cluster checkpoint

For a coordinated checkpoint, stop client writes, confirm the expected
data is visible, and shut down all nodes cleanly. Keep every node stopped
while taking the checkpoint. With all data directories mounted on one
host, run the Python 3.12+ checkpoint tool:

```sh
python3 test/cluster/checkpoint.py backup /backup/run1 n0=/data/n0 n1=/data/n1 n2=/data/n2
python3 test/cluster/checkpoint.py restore /backup/run1 n0=/restore/n0 n1=/restore/n1 n2=/restore/n2
```

The checkpoint includes Raft state, issued keys, and shard data. Restore
every node with its original identity and peer addresses, and supply its
original certificate configuration and startup flags. Verify client-visible
data and measure the restore time from backup retrieval before accepting
traffic. If the restore process itself is interrupted while publishing
its directories, inspect the destinations and retry with fresh paths.
Keep every member stopped until all directories have been restored.
An online
`/backup` archive on a cluster member is a set of tenant snapshots for that
member. Use the stopped checkpoint for cluster recovery.

### Conditional upserts

Pass the `sequence` returned by Get as `if_sequence` on Insert to reject
the write if the owning shard tenant has changed. A mismatch returns
gRPC `ABORTED` or HTTP 409. Any intervening write on that shard tenant
can invalidate the sequence. Use this only after all nodes support the
field. The cluster protocol now records shard commits and promotions in
Raft. Stop the entire cluster for an upgrade from v0.5.2. For rollback,
restore a checkpoint taken before the upgrade using the previous binaries.
The single-node container test verifies both version transitions using a
persistent volume.

### Cluster API keys

Issued-key changes are applied in Raft log order. Members update their
local authentication view as they apply the log. Upgrade every member
together with the cluster stopped when moving from v0.5.3 to v0.5.4. Older voters cannot apply the new key
mutation command. Roll back using a checkpoint taken before the upgrade.

## Limits

- The shard count can't change after the cluster starts.
- A search needs every shard to answer; if a shard has no reachable copy
  the search fails rather than returning partial results.
- Each server's API is served with its cluster certificate; there's no
  separate public certificate in cluster mode.
