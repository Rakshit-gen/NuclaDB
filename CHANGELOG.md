# Changelog

User-visible changes in each release. Versions follow semver; before 1.0
a minor release may break compatibility. The full commit list for each
release is on its GitHub release page.

## Unreleased

## 1.2.3 (2026-12-24)

- Fix a cluster replica that could keep needing full snapshots. The leader opened its WAL only after it had sent the snapshot, so a snapshot taken during a slow transfer removed the records between the two. The replica refused the gap and asked for another snapshot. The leader now opens the WAL together with the snapshot.
- Fix `Get` returning one upsert's vector with the metadata of the write before it. A write updated the vector and then the metadata, and a read in between saw both halves.
- Fix `UpdateMetadata` reporting success for an id that a concurrent delete had just removed. It now returns not found.

## 1.2.2 (2026-12-22)

There is no 1.2.1 release. Its tag was pushed before this changelog was merged, and no release was built from it.


- The Docker image creates the tenants listed in `NUCLADB_BOOT_TENANTS` (comma-separated `name:dim` pairs) every time it starts, using the `NUCLADB_API_KEY` admin key. Tenants that already exist are left as they are. This is for hosts with no disk, such as Render's free tier, where a restart drops every tenant. Without the variable the image starts exactly as before.

## 1.2.0 (2026-12-19)

- A cluster replica that missed a snapshot catches up from the leader's kept WAL files instead of copying the whole shard. Each shard copy keeps up to 64 MiB of WAL after a snapshot, set with `-wal-retention-bytes`. If the kept files don't reach back far enough, the replica gets a full snapshot as before. Catching up on 500 missed writes to a 20,000-vector tenant took 74 ms, against 177 ms by snapshot.
- Fix a replica that could resume with a write the shard never had. The check before resuming compared only the replica's last record with the leader's, so an earlier difference went unnoticed. It now compares a hash of the whole WAL history. A shard copy written by an older version has no such history and is copied in full once.
- Replicas apply bursts of inserts in batches instead of one at a time.
- `nucladbd` refuses to start with an argument that isn't a flag. It used to ignore every flag after one, so `nucladbd -require-tenant true -api-keys keys.json` ran without API keys. On/off flags take a value only as `-flag=false`. `cluster-certs` and `cluster-leave` check the same way.
- `nucladb-cli` refuses a `-filter` or `-meta` without `=`, and applies every `-filter` when several name the same key. It used to drop the first kind and all but the last of the second, so `delete -filter draft -where year:lt:2024` deleted everything before 2024.
- `nucladb-cli import` keeps each item's `text`, `sparse` and `named_vectors`. It used to drop them.
- `nucladb-cli` commands that take one argument refuse more. `delete 1 2` used to delete only 1, and `import *.jsonl` read only the first file.

## 1.1.0 (2026-12-02)

- A shard leader that Raft confirmed serves reads for 200 ms without asking again. A node that takes over a shard holds its writes for 400 ms, at admission and again at acknowledgement, so no former leader can still be serving reads that miss them. A lease must hold on both the monotonic and the wall clock, so a machine that slept doesn't keep one. On a 3-node laptop cluster, single-client cluster search rose 42% to 68% with recall unchanged. Writes to a shard can wait up to 400 ms after it changes leader.
- A TLA+ model of the lease and write path (`spec/tla`), checked in CI, and Go tests that fail when either handover wait is removed.
- HNSW search allocates 160 bytes instead of 1,057 per query, in one allocation instead of two.
- Leadership checks wait for the leader to apply an entry from its own term instead of running a Raft barrier.
- Writers to one shard share a Raft commit in replica-ack mode.
- AVX2/FMA distance kernels on amd64, chosen at startup.
- Filtered search skips re-checking candidates that an `eq`, `in` or `exists` index lookup already produced.
- Shard leaders are spread evenly across nodes.
- On 3 GCP n2-standard-4 nodes, cluster search at 32 clients went from 2,113 to 3,256 QPS and replicated writes at 48 writers from 1,239 to 1,700 per second.
- Fix a crash (`fatal error: concurrent map read and map write` in the HNSW graph) during parallel batch inserts, which WAL replay uses on restart. A node could land below layers other nodes still linked it on, after an upsert or after every reachable node was deleted. The next parallel batch then grew the shared upper-layer map from several goroutines. Upserts now keep a node's layers, a new entry point reaches the top layer, and the batch linker grows any missing layer before its parallel step. Graphs restored from v1.0.0 snapshots are repaired the same way.
- Add a SIGKILL recovery test with concurrent inserts, upserts, deletes, metadata updates and snapshots at GOMAXPROCS 1, 4, 8 and 16. It checks every acknowledged vector, id and metadata value after each restart. `NUCLADB_CHAOS_RACE=1` runs the daemon under the race detector.
- Search for a group commit's new vectors in parallel from 4 inserts up, down from 2×GOMAXPROCS. The graph step of a small group had taken longer than its fsync. Durable single-vector inserts rose 23% at 8 concurrent clients and 52% at 32 on an M4, with recall unchanged.
- Cluster reads of one shard no longer run one at a time. Reads still never overlap a local write that is waiting for its replica. Concurrent reads and writes of a shard share one leadership check with the Raft leader. Each request is still answered by a check that started after it arrived.
- Leadership checks and replica-progress queries between cluster nodes reuse connections. A busy node had opened one per check and ran out of local ports, failing reads with `can't assign requested address`. Calls that change state still use a new connection each time.
- A local search that finds every slot of its tenant taken waits up to one second for one instead of failing at once. A cluster node runs one search per shard it holds, so 16 to 32 concurrent clients had been getting `too many concurrent searches` errors.

## 1.0.0 (2026-11-30)

- Roll back published checkpoint directories if a later directory publication or sync fails.
- Verify every seeded and acknowledged record after local cluster recovery. Probe acknowledged records during fault tests and verify restored keys during readback.
- Avoid copying Raft state on the cluster write path and look up the requested tenant directly when verifying a durable follower prefix.
- Extend the durable-write, query isolation, recovery, and filtered retrieval benchmarks. Cluster fault and recovery evidence remains limited to single-host tests.

## 0.5.4 (2026-11-30)

- Apply concurrent cluster API-key changes atomically through Raft.
- Retry cluster writes only after a confirmed pre-storage rejection. Report partial batch outcomes through gRPC and REST.
- Stage checkpoint restores before exposing destinations and verify recovered data with an issued key.
- Bound search and WAL allocations, constrain storage paths, and update affected dependencies.
- Upgrade clusters from v0.5.3 with every member stopped. Roll back by restoring a pre-upgrade checkpoint under v0.5.3.

## 0.5.3 (2026-11-30)

### Added

- Conditional upserts through REST and gRPC using the sequence returned
  by Get.
- Cluster checkpoints with shard data, Raft topology, and issued keys.
  Streaming backups include a per-tenant snapshot manifest.
- Readiness and liveness endpoints, plus per-stage write-path metrics.

### Changed

- In replica-ack mode, synchronous shard WAL and Raft commit watermarks
  protect acknowledged writes across promotion. Quorum fences guard
  local reads and writes.
- Buffered Raft proposals and faster quorum fences reduce write overhead.
- Expensive searches have a separate admission queue.
  `nucladbd -expensive-search-limit` configures 1–127 concurrent local
  expensive searches. Set it to 0 to use half of Go CPU parallelism,
  with a minimum of one.
- Cluster upgrades from v0.5.2 require a full stop. Rollback uses a
  pre-upgrade checkpoint. See the [deployment guide](docs/deploy.md).

### Fixed

- Recovery reports corrupt complete WAL records. Incomplete trailing
  frames can still be discarded after a crash.
- Extreme finite vectors produce finite search scores, and search
  request bounds are checked before cluster routing.
- Shard reconfiguration releases obsolete move holds when the replica
  or leader plan changes.

## 0.5.2 (2026-11-29)

### Fixed
- Cluster keyword and hybrid search use cluster-wide BM25 statistics so
  scores are comparable across shards. Ties are resolved by vector ID.

### Security
- Releases are gated on vet, race tests and govulncheck, sign
  `checksums.txt` with Sigstore, attach an SPDX SBOM per archive, and get
  GitHub build provenance attestations.
- `install.sh` refuses a release after v0.5.1 unless its signature, tied
  to the release workflow and tag, checks out with `cosign` or `gh`
  (`NUCLADB_VERIFY=none` opts out; `require` also refuses older unsigned
  releases). It builds from source only with
  `NUCLADB_BUILD_FROM_SOURCE=1`, at the requested version and never with
  `require`, and fails when it can't find the latest release.
- Builds use Go 1.26.11 (release builds were on 1.26.0, with standard
  library vulnerabilities reachable from NuclaDB's code) and
  OpenTelemetry 1.47.
- Docker base images move to alpine 3.24, pinned by digest.
- CI uses a read-only token, keeps no checkout credentials, and pins
  actions by commit SHA. New govulncheck, dependency review, fuzz and
  OpenSSF Scorecard workflows.

## 0.5.1 (2026-11-29)

### Fixed
- Cluster: a read could see a write that hadn't been confirmed by a
  replica, breaking linearizability across failover. Such reads are now
  refused until the write is settled.
- `UpdateMetadata` counts kept fields correctly; cosine tenants refuse
  all-zero named vectors.
- `nucladb-cli get -json` includes text, sparse and named vectors.

## 0.5.0 (2026-11-29)

### Added
- BM25 keyword search, sparse vectors and hybrid search.
- Named vectors, `group_by`, `max_score`, exists and range filters.
- Batch search, batch get, and vectors in search results.
- Filtered listing and delete by filter.
- TypeScript and Go clients.
- Cluster fault test workload, runnable on one machine or three servers.

### Changed
- Cluster writes keep flowing through the loss and return of a node, and
  shard copies survive a full cluster restart.
- Filters matching most of a tenant walk the graph instead of scanning.

### Fixed
- A shard's move is cleared when the fence on its old leader fails.
- A sparse vector at the 1,024-entry limit fits.

## 0.4.0 (2026-11-29)

### Added
- Optional per-tenant `fsync=interval` mode for faster single writes.
- Typed metadata: numbers, bools and lists of strings.
- Any string is accepted as a vector id.

### Fixed
- Cluster data loss when a shard changed leader under load.
- A data race between `Store.Close` and the idle-tenant sweep.

## 0.3.0 (2026-11-29)

### Added
- `nucladbd -require-tenant` refuses data calls with no `tenant_id`.
- Typed quota errors and typed Python client exceptions.
- Python client published to PyPI on release tags.

### Changed
- Filters are applied during the graph walk instead of after it.
- The data directory is locked against a second server.
- Damaged tenants are reported instead of failing with a bare internal
  error; `metadata.json` is checksummed.

## 0.2.0 (2026-11-29)

### Added
- sq8 index: a graph searched on 8-bit codes, rescored on full vectors.
- `nucladb-cli` takes plain arguments and imports JSON lines.

### Changed
- Faster HNSW search and lower memory use.
- `Delete` reports whether the id was stored.

## 0.1.0 (2026-11-28)

First release: the HNSW engine with a crash-safe WAL and snapshots,
gRPC and REST APIs, multi-tenancy with quotas and rate limits, API keys
and TLS, Raft-managed clusters with per-shard replication, online backup,
OpenTelemetry tracing and Prometheus metrics, `nucladb-cli` with
quickstart, and the Python client.
