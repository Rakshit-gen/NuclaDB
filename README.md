# NuclaDB

NuclaDB is a vector database. You store lists of numbers (vectors), and it
quickly finds the ones closest to a list you ask about.

That's how "find similar" works in most apps today. An embedding model
turns a piece of text, an image or a product into a vector, so that
similar things get similar numbers. A vector database keeps millions of
these and answers "what's most like this?" in a fraction of a millisecond.
It's what powers semantic search, recommendations, and the memory that
AI assistants look things up in.

NuclaDB is written from scratch in Go. The search index, the storage that
survives crashes and the cluster that copies data between servers are all
in this repo, not borrowed from another database.

## What you get

- **Fast search.** On the standard SIFT test of 1 million vectors it
  answers 1.6 to 2.3 times more searches per second than Qdrant, a popular
  open-source vector database, while finding the same results.
  [How that was measured](docs/benchmarks.md).
- **No lost writes.** Every write is on disk before the server says OK,
  and crash tests check that nothing confirmed goes missing.
- **Separate collections.** Each collection (called a tenant) has its own
  vector size, limits and access keys, and can't see the others.
- **Less memory when you need it.** Start the server with `-index sq8` and
  it uses about half the memory, at the same speed and accuracy.
- **Filters.** Search only among items whose metadata matches, such as
  `year >= 2024` or `team in (search, ads)`.
- **Many ways in.** A command-line tool, an HTTP/JSON API, gRPC, a
  Python client, and an MCP server so AI agents like Claude can save and
  search notes.
- **A cluster mode** that spreads data over several servers and keeps a
  second copy, so losing one server loses nothing. It's tested with
  several servers on one machine, not yet across a real network.

## Try it in two minutes

Install (Linux or macOS):

```sh
curl -fsSL https://raw.githubusercontent.com/Rakshit-gen/NuclaDB/main/install.sh | sh
```

This puts two programs in `~/.local/bin`: `nucladbd`, the server, and
`nucladb-cli`, the tool you type commands into. To see a short demo,
run `nucladb-cli quickstart`.

Or do it by hand. Start a server in one terminal (it saves to `./data`):

```sh
nucladbd
```

In another terminal, store two items and search:

```sh
nucladb-cli insert 1 0.1,0.2,0.3 title=hello -tenant docs
nucladb-cli insert 2 0.9,-0.1,0.3 title=world -tenant docs
nucladb-cli search 0.1,0.2,0.3 -tenant docs -k 2
```

```
#  ID  SCORE     METADATA
1  1   0.000000  title=hello
2  2   0.551735  title=world
```

Each insert gives an id, the vector and any labels you like. The first
insert creates the `docs` collection, sized for 3-number vectors. The
search returns the closest items first. The score is a distance: 0 is an
exact match and lower means closer. The default way of measuring it,
cosine, compares the direction of the vectors and ignores their length. Real vectors from an embedding model have hundreds of numbers, not
three, but everything works the same way.

To load many items at once, put them in a file, one JSON object per line,
and run `nucladb-cli import items.jsonl -tenant docs`:

```json
{"id": "3", "vector": [0.2, 0.1, 0.4], "metadata": {"title": "three"}}
```

Every command is explained in the [CLI guide](docs/cli.md).

## Use it from code

The server also listens for HTTP on port 8080:

```sh
curl -s localhost:8080/v1/search -d '{"tenant_id": "docs", "query": [0.1, 0.2, 0.3], "top_k": 2}'
```

```json
{"matches":[{"id":"1","score":0,"metadata":{"title":"hello"}},{"id":"3","score":0.06686103,"metadata":{"title":"three"}}]}
```

Requests without a tenant use the `default` one, whose vectors have the
server's `-dim` numbers (128 unless you set it).

From Python (`pip install ./clients/python`):

```python
from nucladb import Client

with Client("localhost:9090", tenant_id="docs") as db:
    db.insert("4", [0.3, 0.3, 0.3], metadata={"title": "four"})
    for match in db.search([0.1, 0.2, 0.3], top_k=2):
        print(match.id, match.score, match.metadata)
```

Every HTTP route, filters and API keys: [server reference](docs/server.md).
Python details: [`clients/python`](clients/python).

## Words you'll see

| Word | Meaning |
|---|---|
| vector | a list of numbers that stands for one item |
| dim | how many numbers each vector has; fixed per collection |
| metric | how closeness is measured: `cosine` (angle), `l2` (straight-line distance) or `dot` |
| tenant | a separate collection with its own vectors, settings and keys |
| top_k, `-k` | how many results to return |
| ef | how hard a search looks. Higher finds more of the true closest items, but is slower. Default 64 |
| recall@10 | of the true 10 closest items, the share a search found. 0.95 means 9.5 of 10 |
| QPS | searches answered per second |

## How fast is it

1 million vectors (the SIFT-1M test set), one search at a time, Apple M4,
measured 2026-11-28. Both find the same share of the true closest items:

| Search effort (ef) | Accuracy (recall@10) | NuclaDB searches/s | Qdrant searches/s |
|---|---|---|---|
| 10 | 0.72 | 8,230 | 5,108 |
| 50 | 0.955 | 5,689 | 2,493 |
| 200 | 0.997 | 1,713 | 996 |

Where Qdrant still does better: its memory footprint is smaller (about
110 MB against 155 to 165 MB with `-index sq8`), and on small collections
of around 10,000 vectors Qdrant with its own compression turned on is
faster than `-index sq8` at high effort. Every number, the settings that
make the comparison fair, and the history of how they got here are in
[docs/benchmarks.md](docs/benchmarks.md).

## Learn more

| If you want to | Read |
|---|---|
| use every CLI command | [docs/cli.md](docs/cli.md) |
| understand each feature, in plain words | [docs/features](docs/features/README.md) |
| see the HTTP API, API keys, limits, tracing | [docs/server.md](docs/server.md) |
| run it on a server or as a cluster, take backups | [docs/deploy.md](docs/deploy.md) |
| see the full benchmark results | [docs/benchmarks.md](docs/benchmarks.md) |
| read why it's built the way it is | [docs/writeups](docs/writeups) |

A hosted demo of the HTTP API runs at https://nucladb-demo.onrender.com/.
It's on a free plan, so the first request after a quiet spell can take
about 30 seconds, and its data resets when it restarts.

## Status and limits

Done and tested: search, crash-safe storage, tenants with quotas and
rate limits, filters, API keys and TLS, the CLI, Python client and MCP
server, Docker packaging, and the sq8 and PQ compressed indexes. CI runs
the full test suite with Go's race detector on every push.

Limits worth knowing:

- The PQ index (`-index pq`) uses less than half the memory of the
  default, but searches 5 to 11 times slower. Prefer sq8.
- Cluster mode is tested with real server processes on one machine, not
  yet on separate machines. A cluster's number of shards is fixed when it
  first starts.

To build from source: `go build ./cmd/...`. To run the tests:
`go test ./... -race`.

## License

MIT, see [`LICENSE`](LICENSE).
