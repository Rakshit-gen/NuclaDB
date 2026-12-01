<p align="center">
  <picture>
    <source media="(prefers-color-scheme: dark)" srcset="docs/logo-dark.svg">
    <img alt="NuclaDB" src="docs/logo-light.svg" width="96" height="96">
  </picture>
</p>

<h1 align="center">NuclaDB</h1>

<p align="center">
  <b>Fast, durable vector search for AI applications</b>
</p>

<p align="center">
  <a href="https://github.com/Rakshit-gen/NuclaDB/actions/workflows/ci.yml"><img src="https://github.com/Rakshit-gen/NuclaDB/actions/workflows/ci.yml/badge.svg" alt="CI"></a>
  <a href="https://github.com/Rakshit-gen/NuclaDB/releases/latest"><img src="https://img.shields.io/github/v/release/Rakshit-gen/NuclaDB" alt="Latest release"></a>
  <a href="LICENSE"><img src="https://img.shields.io/badge/license-MIT-blue" alt="MIT license"></a>
</p>

<p align="center">
  <a href="#getting-started">Getting started</a> ·
  <a href="docs/cli.md">CLI</a> ·
  <a href="docs/server.md">API reference</a> ·
  <a href="docs/benchmarks.md">Benchmarks</a> ·
  <a href="docs/deploy.md">Deployment</a>
</p>

**NuclaDB** is a vector similarity search engine and database. It stores
vectors, the numeric representations that embedding models produce for
text, images and other data, together with metadata, and returns the
stored items most similar to a query. It is suited to semantic search,
recommendations, deduplication and retrieval for AI applications.

NuclaDB combines an HNSW index with a write-ahead log and snapshots for
durability, scalar and product quantization to reduce memory, isolated
tenants with their own quotas and API keys, and a Raft-coordinated cluster
mode. It runs as a single Go binary with no external dependencies. On the
standard SIFT-1M benchmark it serves 1.6 to 2.3 times as many queries per
second as Qdrant at equal recall ([results](docs/benchmarks.md)).

## Getting started

### 1. Install

```sh
v=v1.1.0   # or any release from the releases page
curl -fsSL "https://raw.githubusercontent.com/Rakshit-gen/NuclaDB/$v/install.sh" | NUCLADB_VERSION=$v sh
```

The script installs two binaries into `~/.local/bin`: `nucladbd`, the
server, and `nucladb-cli`, the command-line client. Release builds are
available for Linux and macOS on amd64 and arm64. The script checks the
archive's SHA256, and for releases after v0.5.1 refuses to install
unless the release workflow's signature checks out, using `cosign` or a
logged-in `gh`. `NUCLADB_VERIFY=require` also refuses the unsigned older
releases. Pinning
the script and the release to the same tag means a later change to the
script on `main` can't change what you run. To run with Docker instead, use
`docker compose up` from a clone of this repository.

### 2. Start the server

```sh
nucladbd
```

The server stores its data in `./data` and listens for gRPC on port 9090
and HTTP on port 8080. Without API keys configured, it accepts
connections from the local machine only.

### 3. Add vectors

```sh
nucladb-cli insert 1 0.1,0.2,0.3 title=hello -tenant docs
nucladb-cli insert 2 0.9,-0.1,0.3 title=world -tenant docs
```

Each item has an id, a vector and optional `key=value` metadata. Items
belong to a tenant, an isolated collection; the first insert creates the
`docs` tenant and fixes its vectors at three dimensions. Embedding models
produce vectors of several hundred dimensions, which are used in exactly
the same way.

To load many items, write them to a file with one JSON object per line
and import it:

```json
{"id": "3", "vector": [0.2, 0.1, 0.4], "metadata": {"title": "three"}}
```

```sh
nucladb-cli import items.jsonl -tenant docs
```

### 4. Search

```sh
nucladb-cli search 0.1,0.2,0.3 -tenant docs -k 2
```

```
#  ID  SCORE     METADATA
1  1   0.000000  title=hello
2  3   0.066861  title=three
```

Results are ordered from most to least similar. The score is a distance,
so 0 is an exact match. Tenants use cosine distance by default; `l2`
(scored as squared distance) and `dot` are also available.

The same search over HTTP:

```sh
curl -s localhost:8080/v1/search \
  -d '{"tenant_id": "docs", "query": [0.1, 0.2, 0.3], "top_k": 2}'
```

```json
{"matches":[{"id":"1","score":0,"metadata":{"title":"hello"}},{"id":"3","score":0.06686103,"metadata":{"title":"three"}}]}
```

The [CLI reference](docs/cli.md) covers every command, and
`nucladb-cli quickstart` runs a short guided demo against a temporary
server.

## Clients and APIs

| Interface | Use | Reference |
|---|---|---|
| HTTP/JSON | any language, `curl` | [docs/server.md](docs/server.md#api) |
| gRPC | typed clients, lowest overhead | [`proto/nucladb.proto`](proto/nucladb.proto) |
| `nucladb-cli` | the terminal and shell scripts | [docs/cli.md](docs/cli.md) |
| Python | `pip install ./clients/python` | [clients/python](clients/python) |
| TypeScript / JavaScript | build `clients/typescript` (not on npm yet) | [clients/typescript](clients/typescript) |
| Go | `go get github.com/Rakshit-gen/nucladb/client` | [client](client) |
| MCP server | lets AI agents such as Claude store and search notes | [docs/features/mcp.md](docs/features/mcp.md) |

A Python example:

```python
from nucladb import Client

with Client("localhost:9090", tenant_id="docs") as db:
    db.insert("4", [0.3, 0.3, 0.3], metadata={"title": "four"})
    for match in db.search([0.1, 0.2, 0.3], top_k=2):
        print(match.id, match.score, match.metadata)
```

[`examples/semantic_search_docs.py`](examples/semantic_search_docs.py)
is a complete semantic search application: it embeds a set of Markdown
documents with a local model and searches them by meaning.

## Features

### Approximate nearest-neighbour search

Search runs on an HNSW graph, the index used by most production vector
databases. The `ef` parameter sets how much of the graph each search
explores, trading speed for recall, and can be set per request.
[Details](docs/features/search.md).

### Metadata filtering

Metadata values can be strings, numbers, booleans or lists of strings
such as tags. Searches can be restricted to items whose metadata matches
a set of conditions, such as `year >= 2024` or `team in (search, ads)`. Supported
operators are `eq`, `ne`, `in`, `not_in`, `gt`, `gte`, `lt`, `lte` and
`exists`. When a filter matches few items, those items are compared
exactly, so selective filters still return a complete result.

### Keyword, sparse and hybrid search

Vectors can also carry text and a sparse vector. Text is ranked by BM25,
sparse vectors by dot product, and either can be mixed with a dense
query through reciprocal rank fusion.
[Details](docs/features/keyword.md).

### Named vectors

A record can hold several embeddings under names, such as a title and a
body embedding, each with its own index and searched with
`vector_name`. [Details](docs/features/named-vectors.md).

### Quantization

Two compressed index types reduce memory use. `sq8` stores each dimension
in one byte and keeps full-precision vectors on disk for a final
re-check; on SIFT-1M it uses about half the memory of the default index
at the same recall and speed. `pq` (product quantization) compresses
further, at the cost of slower searches.
[Details](docs/features/compression.md).

### Durability

Every write is recorded in a write-ahead log and flushed to disk before
it is acknowledged. Periodic snapshots keep restarts fast. Crash tests in
[`test/chaos`](test/chaos) kill the server mid-write and verify that no
acknowledged write is lost. [Details](docs/features/durability.md).

### Multi-tenancy and access control

Each tenant has its own index, storage files, vector dimension, distance
metric, vector quota and request-rate limit. API keys can be limited to
specific tenants, issued and revoked at runtime, and are stored only as
hashes. The server supports TLS for both gRPC and HTTP.
[Details](docs/features/tenants.md).

### Distributed deployment

In cluster mode, each tenant is split into shards that are replicated
across servers over mutual TLS, with membership coordinated by Raft. A
write is acknowledged once a second replica has it on disk, a failed
shard leader is replaced automatically, and servers can join or leave a
running cluster. [Details](docs/features/cluster.md).

### Observability

The server exposes Prometheus metrics at `/metrics`, a health check at
`/healthz` and the standard gRPC health service, and can export
OpenTelemetry traces. [Details](docs/server.md#tracing-and-metrics).

## Benchmarks

SIFT-1M (1,000,000 vectors of 128 dimensions, 10,000 queries), one client
issuing queries sequentially over gRPC against Qdrant 1.19 with
equivalent index settings, on an Apple M4. Measured 2026-11-28.

| ef | Recall@10, NuclaDB | Recall@10, Qdrant | Queries/s, NuclaDB | Queries/s, Qdrant |
|---|---|---|---|---|
| 10 | 0.724 | 0.723 | 8,230 | 5,108 |
| 50 | 0.955 | 0.954 | 5,689 | 2,493 |
| 100 | 0.986 | 0.988 | 2,786 | 1,615 |
| 200 | 0.997 | 0.996 | 1,713 | 996 |

Qdrant keeps a smaller memory footprint, and on small collections its
int8 quantization is faster than NuclaDB's `sq8` at high `ef`. The
[full results](docs/benchmarks.md) cover both indexes, memory, build
times, concurrent load and the settings used to keep the comparison fair.

A 3-node cluster on separate Google Cloud VMs (4 vCPU each, TLS, writes
wait for a replica) confirmed 846 writes/s with 12 writers and 1,707/s
with 48, and served 3,256 searches/s at 32 clients on the
`experiment/perf-targets` branch, against 755/s, 1,268/s and 2,195/s on
`main`. A node killed mid-write lost no acknowledged write.
[Details](bench/results-perf-targets.md).

On a Google Cloud n2-standard-4 VM, standalone SIFT-1M search at `ef=50`
rose from 1,689 to 2,064 queries/s (+22%) at about 95.5% recall@10.
NuclaDB search RSS fell from 865.5 to 810.4 MB. Qdrant 1.20.3
served 1,871 queries/s at 95.54% recall@10 and 715.0 MB RSS in the
same run. [Cloud SIFT-1M results](bench/results-perf-targets.md#standalone-sift-1m-on-google-cloud).

## Documentation

- [CLI reference](docs/cli.md)
- [Feature guides](docs/features/README.md)
- [Server and API reference](docs/server.md)
- [Running in production, clusters and backups](docs/deploy.md)
- [Benchmarks](docs/benchmarks.md)
- Design notes: [durability](docs/writeups/01-wal-then-snapshot.md),
  [HNSW tuning](docs/writeups/02-hnsw-ef-tuning.md),
  [product quantization](docs/writeups/03-product-quantization-cost.md),
  [Raft](docs/writeups/04-what-raft-gave-and-cost.md)

A hosted instance of the HTTP API runs at
https://nucladb-demo.onrender.com/docs. It uses a free plan, so the first
request after a period of inactivity can take about 30 seconds, and its
data is reset on restart.

## Project status

Single-server deployments are stable and covered by unit, crash-recovery
and race-detector tests on every change. Known limitations:

- Cluster mode has been tested on one machine and on 3 separate cloud
  VMs, but not yet in long-running production use. The shard count is
  fixed when a cluster is created.
- The `pq` index searches 5 to 11 times slower than the default index;
  `sq8` is the recommended way to reduce memory.

## Building from source

Requires Go 1.26 or later.

```sh
git clone https://github.com/Rakshit-gen/NuclaDB.git
cd NuclaDB
go build -o bin/ ./cmd/nucladbd ./cmd/nucladb-cli
go test -race ./...
```

Contributions are welcome. Please open an issue to discuss larger changes
before submitting a pull request.

## License

NuclaDB is released under the [MIT License](LICENSE).
