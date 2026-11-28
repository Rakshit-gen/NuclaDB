# NuclaDB

A vector search engine written from scratch in Go. The server,
`nucladbd`, runs HNSW indexing, a crash-safe write-ahead log, mmap-backed
snapshot persistence, tenant-isolated multi-tenancy with quotas and rate
limiting, OpenTelemetry tracing, Prometheus metrics, and a gRPC + REST API,
with a CLI alongside. It is benchmarked head-to-head against a real Qdrant
instance, and it is not a wrapper around one.

An sq8 index (`-index sq8`) walks the graph over one-byte codes and keeps
full vectors in a file: on SIFT-1M it matches the full-vector graph's
recall and speed in about half the RSS.

Two newer parts come with limits worth knowing up front:

- a PQ index (`-index pq`) that searches compressed codes instead of a
  graph, with full vectors on disk: 43% of HNSW's memory at 1M vectors,
  but 5 to 11 times slower searches
- a cluster mode (`-cluster-peers`) that shards every tenant over
  several servers with Raft and WAL replication over mutual TLS. It's
  tested with real processes on one machine, not yet on a real network

See [Status](#status).

Every number in this README and in `bench/results.md` comes from actually
running the code. Where NuclaDB loses to Qdrant, that's reported too: see
[Benchmarks](#benchmarks) and `docs/writeups/`.

## Why this exists

Most "vector database" side projects wrap an existing engine (Qdrant,
Pinecone, pgvector) behind an app. NuclaDB is the other direction: the
internals those engines are built from, implemented and tested directly
(the HNSW graph, the durability layer, the compression, the multi-tenant
isolation), so the interesting engineering is in this repo, not imported
from one.

## Architecture

```
                     ┌─────────────────────────┐
   gRPC (:9090) ───▶ │                         │
                     │   internal/api/grpc     │
   REST  (:8080) ──▶ │   internal/api/gateway  │
                     │                         │
                     └───────────┬─────────────┘
                                 │
                     ┌───────────▼─────────────┐
                     │   internal/engine.Store  │  tenant routing,
                     │                          │  quotas, rate limits
                     └───────────┬─────────────┘
                                 │  one Engine per tenant
                     ┌───────────▼─────────────┐
                     │   internal/engine.Engine │
                     │                          │
                     │  ┌────────┐  ┌─────────┐│
                     │  │  WAL   │─▶│  HNSW   ││  internal/index/hnsw
                     │  │ (fsync)│  │  graph  ││  internal/index/pq (optional)
                     │  └────────┘  └────┬────┘│
                     │                    │     │
                     │              ┌─────▼───┐│
                     │              │ snapshot ││  internal/storage/segment
                     │              │  (mmap)  ││  internal/storage/wal
                     │              └─────────┘│
                     └──────────────────────────┘
```

Every write is WAL-logged (fsync'd) before it touches the graph; periodic
snapshots let restart skip replaying the WAL from empty. See
`docs/writeups/01-wal-then-snapshot.md` for what that durability guarantee
actually costs, measured.

## Quickstart

```sh
curl -fsSL https://raw.githubusercontent.com/Rakshit-gen/NuclaDB/main/install.sh | sh
nucladb-cli quickstart
```

That installs `nucladbd` and `nucladb-cli` into `~/.local/bin` from the
latest GitHub release (checksum verified; Linux and macOS, amd64 and
arm64), falling back to `go install` if there's no release. Then it runs a scripted insert/search demo against
a throwaway local server, which it then leaves running (until you hit
Ctrl+C) so you can try more commands against it in another terminal, per
the address it prints:

```sh
export NUCLADB_ADDR=127.0.0.1:<port from quickstart's output>
nucladb-cli insert -id=1 -vector=1,0,0,0 -meta=team=search
nucladb-cli search -vector=1,0,0,0 -top-k=5
```

Building from source instead:

```sh
go build -o bin/nucladbd ./cmd/nucladbd
go build -o bin/nucladb-cli ./cmd/nucladb-cli

./bin/nucladbd -data-dir=./data -dim=4 -metric=l2 &

export NUCLADB_ADDR=localhost:9090
./bin/nucladb-cli insert -id=1 -vector=1,0,0,0 -meta=team=search
./bin/nucladb-cli search -vector=1,0,0,0 -top-k=5
```

Full command reference: [`docs/cli.md`](docs/cli.md), or as a browsable
page (live at https://nucladb-demo.onrender.com/docs), or open
[`docs/site/index.html`](docs/site/index.html) directly, no build step
(it covers both CLIs end to end).

There's also a Python client and CLI, `pip install`-able as a single
command: [`clients/python`](clients/python).

## Benchmarks

NuclaDB against a real Qdrant 1.19 on SIFT-1M (1,000,000 vectors, 128
dims, the standard 10,000 queries with their official groundtruth). Local
numbers from an Apple M4 (10 cores, 16 GB), measured 2026-11-28, not
production. Both engines run as their own server processes and are driven
over gRPC, with the same HNSW settings (M=16, ef_construct=200), one
graph each, and builds capped at 4 threads:

```sh
# from bench/, after SIFT1M=1 ./download.sh
go build -o ../bin/nucladbd ../cmd/nucladbd
cd cmd/compare && go run . -nucladbd=../../../bin/nucladbd -qdrant=../../.qdrant-bin/qdrant \
  -data=../../data/sift -threads=4 -out=../../results-sift1m.md
# add -index=sq8 for the sq8 index, and -qdrant-sq to give Qdrant int8 quantization too
```

Single connection, sequential queries. Each ef gets one warm-up pass, then
5 measured passes over all 10,000 queries; QPS is the median pass (min-max
in brackets), p50/p95 are over all 50,000 measured queries.

**Default index (HNSW over full vectors) vs Qdrant defaults:**

| ef | NuclaDB recall@10 | Qdrant recall@10 | NuclaDB QPS | Qdrant QPS | NuclaDB p50 / p95 | Qdrant p50 / p95 |
|---|---|---|---|---|---|---|
| 10 | 0.724 | 0.723 | 8230 (7586-8373) | 5108 (4661-5465) | 0.12 / 0.16 ms | 0.18 / 0.27 ms |
| 20 | 0.851 | 0.850 | 7343 (7226-7561) | 4049 (3855-4111) | 0.13 / 0.17 ms | 0.24 / 0.34 ms |
| 50 | 0.955 | 0.954 | 5689 (5577-5827) | 2493 (2437-2528) | 0.18 / 0.20 ms | 0.40 / 0.50 ms |
| 100 | 0.986 | 0.988 | 2786 (2779-2808) | 1615 (1600-1625) | 0.36 / 0.44 ms | 0.63 / 0.75 ms |
| 200 | 0.997 | 0.996 | 1713 (1663-1976) | 996 (992-1112) | 0.58 / 0.72 ms | 1.02 / 1.24 ms |

**`-index sq8` vs Qdrant defaults.** sq8 searches the graph over one-byte
codes and re-checks the best 30 candidates against full vectors, which
stay in a file on disk:

| ef | NuclaDB sq8 recall@10 | Qdrant recall@10 | NuclaDB sq8 QPS | Qdrant QPS |
|---|---|---|---|---|
| 10 | 0.722 | 0.722 | 8490 (5479-9299) | 5326 (5280-5598) |
| 20 | 0.852 | 0.851 | 7229 (6515-7583) | 4124 (4108-4247) |
| 50 | 0.955 | 0.954 | 5143 (3568-5313) | 2414 (2409-2451) |
| 100 | 0.986 | 0.986 | 3430 (3336-3475) | 1630 (1623-1639) |
| 200 | 0.996 | 0.996 | 1845 (1778-1890) | 1008 (996-1119) |

**`-index sq8` vs Qdrant with int8 quantization** (`always_ram`, vectors
on disk, rescoring with oversampling 3):

| ef | NuclaDB sq8 recall@10 | Qdrant int8 recall@10 | NuclaDB sq8 QPS | Qdrant int8 QPS |
|---|---|---|---|---|
| 50 | 0.955 | 0.955 | 5485 (5378-5496) | 4350 (4281-4404) |
| 100 | 0.986 | 0.987 | 3577 (3528-3610) | 2700 (2677-2736) |
| 200 | 0.997 | 0.997 | 1900 (1893-1907) | 1730 (1717-1743) |

Rows below ef 50 are left out of this table because the two don't do the
same work there: oversampling makes Qdrant fetch at least 30 candidates
whatever ef is, so at ef 10 it searches about three times harder (recall
0.906 against 0.721). They're in
[`bench/results-sift1m-sq8-int8.md`](bench/results-sift1m-sq8-int8.md).

**Memory and build**, after the queries above:

| Setup | Build time | RSS | Footprint |
|---|---|---|---|
| NuclaDB HNSW | 2m10s | 775-817 MB | 798-807 MB |
| NuclaDB sq8 | 2m3s-2m5s | 424-440 MB | 154-165 MB |
| Qdrant defaults | 3m30s-4m3s | 715-719 MB | 108-110 MB |
| Qdrant int8 | 1m49s | 850 MB | 242 MB |

RSS counts every page the process has in memory, including file pages the
OS can drop at any time. Footprint (macOS's `footprint` tool, what
Activity Monitor shows) leaves those out.

What this shows: at equal recall NuclaDB answers 1.6-2.3x more queries per
second than Qdrant's defaults with either index, and 1.1-1.3x more than
Qdrant int8 from ef 50 up. With sq8 it uses the least RSS of the four
setups. Qdrant's defaults keep the smallest footprint (about 110 MB
against sq8's 155-165 MB), and NuclaDB's HNSW index keeps every vector in
memory (about 800 MB). Build times are rough: Qdrant's default build
moved between 2m43s and 4m20s across runs on identical settings.

Earlier runs, kept for the record (same harness, but run under `nice -n
15`, which on Apple Silicon tends to put both servers on efficiency cores):

| run | NuclaDB QPS at ef 10 / 100 / 200 | Qdrant QPS at ef 10 / 100 / 200 | builds (NuclaDB / Qdrant) |
|---|---|---|---|
| 2026-11-01 | 5818 / 1348 / 800 | 4828 / 1578 / 969 | 5m53s / 2m43s |
| 2026-11-02 | 6429 / 1204 / 717 | 4568 / 1585 / 967 | 5m34s / 3m29s |

Qdrant's own numbers barely moved between the niced runs and this one, so
NuclaDB's jump comes from the search-path changes below, not from
dropping `nice`.

**What changed in the search path.** Measured in-process on SIFT-1M
(`engine.Store.Search`, one query at a time, 4 threads for the build),
each step against the one before it:

| change | ef=100 search | build |
|---|---|---|
| vectors in flat 8 MB blocks, reused visited sets and heaps, NEON L2 kernel (2.5x faster than the unrolled Go loop at 128 dims), parallel batch linking | 497 µs | 3m53s |
| layer-0 links in flat slot-indexed blocks: one memory access per neighbor list instead of three pointer hops | 335 µs | 3m07s |
| prefetch every 128-byte cache line of each neighbor's vector before scoring, not just the first (measured on a graph restored from a snapshot, 337 µs before) | 274 µs | |

The same 100K-vector test at the commit before this work took 727 µs at
ef=100; the first row's changes alone brought it to 325 µs. An earlier
version of this README showed a 2.3-2.6x in-process gain whose
before-numbers came from a one-thread run that doesn't agree with the old
server's own results, so that table is withdrawn. Over gRPC each query
still pays about 60-140 µs of loopback round trip on this machine (an
empty RPC costs about 62 µs), which Qdrant pays too.

Three settings would each have made this comparison unfair, and earlier
versions of this README were affected by them:

- **Qdrant's segments.** By default Qdrant splits a collection into
  several segments, each its own HNSW graph (5 on this machine), and
  searches every one at the requested ef before merging. Its "ef=10" was
  then about five times NuclaDB's search work. With those defaults Qdrant
  reached recall 0.82 at ef=10 against NuclaDB's 0.71, and was about 2.9x
  faster at equal recall, partly because it searches segments in
  parallel. The harness now sets `default_segment_number: 1` and checks
  that one indexed segment holds every point.
- **REST vs gRPC.** Qdrant used to be driven over REST/JSON while NuclaDB
  used gRPC. Moving Qdrant to gRPC raised its QPS 25-34% at 10K.
- **`full_scan_threshold` and `indexing_threshold`.** Their defaults make
  Qdrant skip the HNSW index on small collections and answer by brute
  force, which gave it 1.0 recall at every ef and a build time that was
  only point ingest. Both are set so Qdrant always builds and uses HNSW,
  and build time waits for indexing to finish.

### SIFT-small (10K vectors)

Same harness and settings on the 10,000-vector SIFT-small set, 100
queries (`-data=../../data/siftsmall`), measured 2026-11-28. At this size
almost any index reaches near-perfect recall, so treat it as a smoke test:

| ef | NuclaDB recall@10 | Qdrant recall@10 | NuclaDB QPS | Qdrant QPS |
|---|---|---|---|---|
| 10 | 0.935 | 0.929 | 8490 | 6885 |
| 50 | 0.996 | 0.996 | 7155 | 5697 |
| 100 | 0.998 | 1.000 | 5642 | 4924 |
| 200 | 1.000 | 1.000 | 4199 | 4159 |

Build: NuclaDB 0.40s, Qdrant 0.82s. RSS 40 MB against 122 MB. With 100
queries per pass these QPS figures are noisy; an earlier run on a quieter
moment measured both engines about 1.8x higher. Here sq8 loses to Qdrant
int8 from ef 50 up (3,824 against 5,936 QPS at ef 100,
[`bench/results-sq8-int8.md`](bench/results-sq8-int8.md)): the 1M lead
doesn't hold at this size. NuclaDB's own build of this set went
from 43.9s to 3.2s by sharing one WAL fsync per batch instead of one per
vector, then to about 0.4s through faster distance kernels, a slice-based
graph layout and a parallel batch build (`hnsw.Graph.InsertBatch`). Full
tables are in [`bench/results-sift1m.md`](bench/results-sift1m.md) and
[`bench/results.md`](bench/results.md); methodology is in
[`bench/README.md`](bench/README.md).

### Concurrent throughput

The table above is single-connection and sequential (latency-bound).
`bench/cmd/loadtest` is the closed-loop version: a pool of gRPC
connections, N workers looping searches for a fixed window, against the
same real `nucladbd`. 10,000 vectors, `ef=100` (recall@10 1.000),
median of three runs on a 10-core machine shared by the load generator,
server, and mock:

| connections | searches/s | p50 | p99 |
|---|---|---|---|
| 1 | 3,800 | 0.26 ms | 0.54 ms |
| 8 | 16,450 | 0.46 ms | 1.2 ms |
| 16 | 18,260 | 0.72 ms | 2.9 ms |
| 32 | 20,900 | 1.3 ms | 5.7 ms |
| 64 | 20,000 | 2.4 ms | 14 ms |
| 128 | 21,900 | 4.4 ms | 30 ms |

Throughput levels off around **~21,000 searches/s** (peak 23,300); past
~32 connections, added concurrency buys latency, not throughput.
Searches hold the HNSW graph's read lock for the whole traversal; an
insert now takes the write lock only to link a node in, after finding
its neighbors without it. A 60-second sustained run at
128 connections held ~22,100 searches/s with **0 errored requests**.
Full numbers, including a mixed read/write run, are in
[`bench/results-loadtest.md`](bench/results-loadtest.md).

Product quantization: 57.7% recall@10 at a 16x memory reduction with flat
PQ alone, 99.3% when the top 100 codes are re-ranked against full vectors
(`pq.Index.SearchRerank`). `pq.IVFIndex` adds an inverted file so a search
scans only the lists nearest the query instead of every code. See
[`docs/writeups/03-product-quantization-cost.md`](docs/writeups/03-product-quantization-cost.md).
`nucladbd -index pq` serves tenants this way; numbers are in
[`docs/features/compression.md`](docs/features/compression.md).

## API

The same operations are on gRPC (`proto/nucladb.proto`) and REST:

| REST | What it does |
|---|---|
| `POST /v1/tenants` | create a tenant, optionally with its own `dim`, `metric` (`cosine`, `l2`, `dot`) and quota |
| `GET /v1/tenants` | list tenants with their usage |
| `DELETE /v1/tenants/{id}` | drop a tenant and its files |
| `PUT /v1/tenants/{id}/quota` | change `max_vectors` / `max_qps` |
| `POST /v1/vectors`, `POST /v1/vectors:batch` | upsert one or many vectors |
| `GET`, `PATCH`, `DELETE /v1/vectors/{id}` | read, replace metadata, delete |
| `GET /v1/vectors?page_size=&page_token=` | page through ids |
| `GET /v1/vectors:count` | vector count |
| `POST /v1/search` | top-k search with optional metadata filters |

Search filters go in `where`, a list of `{key, op, value | values}`
clauses that all have to match. Ops: `eq`, `ne`, `in`, `not_in`, `gt`,
`gte`, `lt`, `lte` (compared as numbers) and `exists`:

```sh
curl -s localhost:8080/v1/search -d '{"query":[1,0,0,0],"top_k":5,
  "where":[{"key":"team","op":"in","values":["search","ads"]},
           {"key":"year","op":"gte","value":"2024"}]}'
```

A filter that matches only a few vectors (under `-exact-filter-limit`,
4096 by default) is answered by scoring every match exactly, so a
selective filter still returns a full top-k instead of whatever the graph
walk happened to pass.

**Auth and TLS.** Start `nucladbd` with `-api-keys=keys.json` to require a
key on every request:

```json
[{"key": "at-least-16-characters", "tenants": ["acme"]},
 {"key": "an-admin-key-for-ops", "tenants": ["*"], "admin": true}]
```

A key only reaches the tenants it lists (`*` for all); creating, listing,
deleting and re-quota'ing tenants needs an admin key. Send it as
`Authorization: Bearer <key>` or `X-API-Key: <key>`. The CLI reads
`NUCLADB_API_KEY`, the Python client takes `api_key=`. Add
`-tls-cert`/`-tls-key` to serve both gRPC and REST over TLS
(`NUCLADB_TLS=1` for the CLI, `tls=True` in Python). Without
`-api-keys`, every request is allowed only on the default loopback listeners,
which is what the local quickstart uses. A key can also be supplied directly
through `NUCLADB_API_KEY`; it becomes an all-tenant admin key. Binding either
listener to a non-loopback address without authentication is refused unless
you explicitly pass `-allow-unauthenticated`. When authentication is enabled,
`/metrics` requires an admin key; `/healthz` remains public for orchestrators.

**Issuing keys.** On a server that requires keys, an admin key can issue
more at runtime instead of editing the keys file:

```
nucladb-cli create-key -name=ci -tenants=acme -ttl=720h   # prints the key once
nucladb-cli keys                                          # ids and details, never the keys
nucladb-cli revoke-key -id=key_ddd0ac962897ef9a
```

The same is `POST`/`GET`/`DELETE /v1/keys` over REST and
`create_api_key`/`list_api_keys`/`revoke_api_key` in Python. Issued keys
look like `nk_` plus 32 random characters (192 bits) and work exactly like
keys from the file: a list of tenants, optionally admin, optionally an
expiry. The server stores only a SHA-256 of each one, in `api_keys.json`
in the data dir (mode 0600), so a leaked data dir doesn't leak working
keys and a lost key can only be revoked and replaced. Revoking takes
effect on the next request. Deleting a tenant takes it off every key, so
re-creating the tenant doesn't hand its data to old keys. The root key
from `-api-keys` or `NUCLADB_API_KEY` comes from config, so the API can't
revoke it and you can't lock yourself out.

On a host whose disk doesn't outlast a deploy, keep the issued keys in an
S3-compatible bucket instead (Cloudflare R2's free tier is plenty; AWS S3
and Backblaze B2 work too) by setting:

| Variable | Value |
|---|---|
| `NUCLADB_KEYS_S3_URL` | the object, path-style: `https://<account>.r2.cloudflarestorage.com/<bucket>/api_keys.json` |
| `NUCLADB_KEYS_S3_ACCESS_KEY_ID` | an access key allowed to read and write that bucket |
| `NUCLADB_KEYS_S3_SECRET_ACCESS_KEY` | its secret |
| `NUCLADB_KEYS_S3_REGION` | `auto` for R2 (the default), the bucket's region for S3 |

The object holds the same hash-only list as the file. If the bucket can't
be read at startup, nucladbd exits instead of starting with no keys and
overwriting the list on the next issue.

Other server limits worth knowing: `-max-message-bytes` (64 MiB) caps a
gRPC message or REST body, `top_k` is capped at 1000, `ef_search` at
10000, a vector's metadata at 64 keys and 16 KiB, and `-tenant-idle-timeout` (30m) closes tenants nobody has used so
thousands of them don't all hold files open.

## Feature guides

Plain-language guides to each part, with the measured numbers behind it:
[`docs/features`](docs/features/README.md).

## Design writeups

- [Why WAL-then-snapshot, and what it actually costs](docs/writeups/01-wal-then-snapshot.md)
- [Tuning HNSW: what the recall/latency curve actually looks like](docs/writeups/02-hnsw-ef-tuning.md)
- [What product quantization actually cost](docs/writeups/03-product-quantization-cost.md)
- [What Raft gave the system and what it cost](docs/writeups/04-what-raft-gave-and-cost.md)

## Multi-tenancy

Every collection is tenant-isolated: separate graph, WAL, and snapshot
files on disk per tenant, with independent storage quotas and rate
limits enforced before a request reaches the engine
(`internal/engine/store.go`). See `docs/cli.md`'s multi-tenancy section.

## Observability

Every gRPC call gets an OpenTelemetry trace span and is recorded into
Prometheus request-count/duration histograms; `/metrics` is served
alongside the REST API (and requires an admin key when API authentication is
enabled). Span export is off by default (a server that
serializes a span per RPC pays for it on the hot path whether or not
anyone reads the traces); set `OTEL_EXPORTER_OTLP_ENDPOINT` to send spans
to a collector, or `NUCLADB_TRACE_STDOUT=1` to pretty-print them to
stdout for local inspection.

## Deploying

Running your own server or cluster, backups and limits:
[`docs/deploy.md`](docs/deploy.md).

**Live demo**: https://nucladb-demo.onrender.com/ (authenticated REST API;
free tier, so the first request after idle may take ~30s to spin up).

`render.yaml` is a Render Blueprint: connect this repo at
[render.com](https://render.com) (New → Blueprint), and it builds
`Dockerfile` and deploys the REST/JSON API on Render's free web-service
tier, with the public `/healthz` endpoint as the health check. Render generates
the deployment's admin key as `NUCLADB_API_KEY`. The free tier has no
persistent disk, so stored vectors are lost on each redeploy or restart;
for those to last, attach a Render disk at `/data` (the container's data
dir; needs a paid plan). Issued API keys survive if you fill in the
`NUCLADB_KEYS_S3_*` variables (see API keys above) with a free R2 bucket;
the Blueprint asks for them.

`docker-entrypoint.sh` binds the REST gateway to Render's dynamically
assigned `$PORT` (Docker's exec-form `ENTRYPOINT` can't expand that
itself, hence the small shell wrapper), verified locally by simulating
Render's `$PORT` injection against the real binary before trusting it.

**Honest limitation**: the free tier has no persistent disk attached
here, so the demo instance's data resets on restart/redeploy/inactivity
spin-down. That's fine for a live demo proving the API works, but it's
not a durability claim: the WAL/snapshot durability guarantees are real
and tested (see `test/chaos/`), they just need an actual persistent
volume attached (a Render paid disk, or any real deployment target) to
apply across restarts of the demo itself.

## Status

Single node, done and running in `nucladbd`: HNSW, WAL, snapshots,
multi-tenancy with per-tenant dimension and metric, the gRPC/REST API with
filters, API keys and TLS, and the CLI. Docker packaging is in
`Dockerfile` and `docker-compose.yml`, crash tests are in `test/chaos`, and
CI runs gofmt, vet and the race-enabled test suite on every push.

Also run by the server, with limits:

- `-index sq8`: the HNSW graph over one-byte codes, with full vectors in
  a file read back to re-check the best 30 candidates. On SIFT-1M it used
  424-440 MB RSS against HNSW's 775-817 MB at the same recall and speed.
  On 10K vectors it's slower than Qdrant int8 at ef 50 and up.
- `-index pq`: product quantization with an inverted file instead of an
  HNSW graph. On SIFT-1M it used 446 MB against HNSW's 1,034 MB and built
  in 1m22s against 2m8s, but searched 5 to 11 times slower. Full vectors
  are kept in a file and read back for the exact re-check.
- cluster mode (`-cluster-node-id`, `-cluster-peers`): every tenant is
  split into shards, each with copies on more than one server, over
  mutual TLS. Writes are confirmed once a second copy has them on disk,
  a failed shard leader is replaced by its most caught-up copy, and
  servers join (`-cluster-join`) and leave (`nucladbd cluster-leave`)
  while running, with shard data copied before ownership moves. See
  [`docs/features/cluster.md`](docs/features/cluster.md) for what's
  tested and its limits, and [`docs/deploy.md`](docs/deploy.md) to run one.
- Jepsen-style linearizability tests in `test/jepsen`, which run a real
  in-process 2-node cluster through `porcupine`.

Not done: changing a cluster's shard count after it starts, and testing
a cluster across real machines rather than processes on one. Backups
are `GET /backup` (see [`docs/deploy.md`](docs/deploy.md#backups)).
Test suite: `go test ./... -race`.

## License

MIT, see [`LICENSE`](LICENSE).
