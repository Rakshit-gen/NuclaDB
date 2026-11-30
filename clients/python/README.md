# nucladb (Python client)

A thin Python client for [NuclaDB](../../README.md), generated from the
same `proto/nucladb.proto` gRPC contract the Go server implements,
wrapped in a small pythonic layer (a context manager, plain dicts/lists
instead of protobuf messages) plus a `nucladb` command-line tool with
the same commands as the Go `nucladb-cli` (see `../../docs/cli.md`).

## Install

```
pip install ./clients/python
```

That's the one command: it puts both the `nucladb` library and the
`nucladb` CLI on your `PATH` (via the `[project.scripts]` entry point in
`pyproject.toml`), no separate build step. (Named `nucladb`, not
`nucladb-cli`, to avoid colliding with the Go binary of that name if
both are ever installed on the same machine.)

## CLI

```
$ export NUCLADB_ADDR=localhost:9090   # or pass --addr
$ nucladb ping
ok
$ nucladb insert --id 1 --vector 1,0,0,0 --meta team=search
inserted id=1
$ nucladb search --vector 1,0,0,0 --top-k 3
1	score=0.000000	{'team': 'search'}
$ nucladb count
1
$ nucladb get --id 1
1	1,0,0,0	{'team': 'search'}
$ nucladb delete --id 1
deleted=true
```

`list` prints every stored id, one per line.

Run `nucladb <command> --help` for a command's full flag list. Every
data command also accepts `--tenant` at the top level, same semantics
as the Go CLI: omit it for the reserved `default` tenant. For a server
run with `-api-keys`, set `NUCLADB_API_KEY`; set `NUCLADB_TLS=1` if it
serves TLS.

## Library

```python
from nucladb import Client, DistanceMetric

with Client("localhost:9090", tenant_id="docs") as db:
    # metadata values: str, int, float, bool, or a list of str
    db.insert("1", [1.0, 0.0, 0.0, 0.0], metadata={"team": "search", "year": 2025, "tags": ["go", "db"]})
    for match in db.search([1.0, 0.0, 0.0, 0.0], top_k=3):
        print(match.id, match.score, match.metadata)

    # where clauses: (key, op) or (key, op, value); all must match
    db.search([1.0, 0.0, 0.0, 0.0], where=[("year", "gte", 2024), ("team", "in", ["search", "ads"])])
    db.search([1.0, 0.0, 0.0, 0.0], filters={"tags": "db"})  # any list item matches
    db.search([1.0, 0.0, 0.0, 0.0], max_score=0.3)  # drop matches scored above 0.3
    db.search([1.0, 0.0, 0.0, 0.0], with_vectors=True)[0].values
    db.insert("9", [0.0, 0.0, 1.0, 0.0], text="raft leader election", sparse={3: 1.5})
    db.search(None, text_query="leader")            # keyword search, BM25
    db.search([1.0, 0.0, 0.0, 0.0], text_query="leader")  # hybrid, rank fusion
    db.search_groups([1.0, 0.0, 0.0, 0.0], "team", group_size=2)  # [(key, matches), ...]
    db.insert("10", [0.0, 1.0, 0.0, 0.0], named_vectors={"title": [1.0, 0.0]})
    db.search([1.0, 0.0], vector_name="title")
    db.get_record("10")  # Record(values, metadata, text, sparse, named_vectors)
    db.search_batch([{"query": [1.0, 0.0, 0.0, 0.0], "top_k": 3}, {"query": [0.0, 1.0, 0.0, 0.0]}])

    db.get("1")                                 # (vector, metadata), or None
    db.get_many(["1", "2"])                     # {id: (vector, metadata)} for the stored ones
    list(db.list(where=[("year", "gte", 2024)]))  # matching ids, in order
    db.delete_where(filters={"draft": True})    # deletes the matches, returns how many
    db.update_metadata("1", {"team": "infra"})  # replaces all metadata
    ids = list(db.list())                       # pages through every id
    db.count()

    # tenant admin (needs an admin key when the server uses -api-keys)
    db.create_tenant("acme", dim=384, metric=DistanceMetric.COSINE, max_vectors=1_000_000)
    db.set_quota("acme", max_qps=50)
    db.list_tenants()
    db.delete_tenant("acme")

    # API keys (needs an admin key; the server must require keys)
    key, info = db.create_api_key(["acme"], name="ci", ttl_seconds=30 * 86400)
    db.list_api_keys()                          # ids and details, never the keys
    db.revoke_api_key(info.id)
```

`create_api_key` is the only time a key is returned; the server stores a
hash of it.

`Client(address, tenant_id="", api_key="", tls=False, timeout=30)`:
`tenant_id` scopes every data call, `api_key` is sent as a bearer token,
`tls=True` connects with the system's root certificates, and `timeout` is
each call's deadline in seconds (`None` waits forever). The client refuses
to send a key without TLS to anything but this machine and raises
`ValueError`; pass `allow_insecure=True` to do it anyway on a network you
trust. `RestClient` does the same for `http://` URLs.

### Errors

`Client` and `RestClient` raise the same exceptions, all subclasses of
`nucladb.NucladbError`, which carries `.code` (the gRPC status name, such
as `"NOT_FOUND"`), `.message`, and `.status` (the HTTP status, for
`RestClient`):

| Exception | When | Retry? |
|---|---|---|
| `InvalidArgument` | wrong vector length, bad filter, bad id | no |
| `NotFound` | tenant missing (a missing vector makes `get` return `None`) | no |
| `AlreadyExists` | `create_tenant` with a taken id | no |
| `Unauthenticated` | no key, or an unknown or expired one | no |
| `PermissionDenied` | the key doesn't cover the tenant or call | no |
| `QuotaExceeded` | the tenant is at `max_vectors` | no; delete or raise the quota |
| `RateLimited` | the tenant is over `max_qps` | yes, after a second |
| `Unavailable` | server or shard unreachable; a write may or may not have landed | only after checking the outcome |

```python
from nucladb import QuotaExceeded

try:
    db.insert("2", vector)
except QuotaExceeded:
    ...
```

`RestClient` retries `RateLimited` itself, waiting for the server's
`Retry-After`. `RestError` is kept as another name for `NucladbError`.

## MCP server

`nucladb-mcp` lets an agent (Claude Code, Claude Desktop, anything that
speaks MCP) store and search text in a NuclaDB tenant. NuclaDB only takes
vectors, so the server turns text into vectors itself with a small local
model, `all-MiniLM-L6-v2` (384 numbers per text, runs on a laptop CPU, no
API key). The text is kept in each vector's metadata so results come back
readable.

```
pip install './clients/python[mcp]'
./bin/nucladbd -data-dir=./data &
NUCLADB_TENANT=memory nucladb-mcp
```

The first start downloads the model (about 90 MB, roughly a minute);
after that it is ready in about 7 seconds. If the tenant doesn't exist,
it is created with 384 dimensions and the cosine metric. If it exists
with a different size, the server refuses to start and says so, rather
than failing on the first write.

### Claude Code

```
claude mcp add nucladb -e NUCLADB_ADDR=localhost:9090 -e NUCLADB_TENANT=memory -- nucladb-mcp
```

### A hosted server

A hosted server, like the one behind the NuclaDB console, only exposes
REST, so point `NUCLADB_URL` at it instead of `NUCLADB_ADDR`. With a
console key, set up the index with 384 dimensions (the model's size) and
use the `tenant_id` the console shows:

```
claude mcp add nucladb \
  -e NUCLADB_URL=https://nucladb-demo.onrender.com \
  -e NUCLADB_TENANT=u-... -e NUCLADB_API_KEY=nk_... -- nucladb-mcp
```

Over REST, `add_texts` sends 10 texts per request and waits out HTTP 429
answers, so it works within a tenant's rate limit: 256 texts take about
26 seconds at 10 per second.

### Claude Desktop

Add this to `claude_desktop_config.json`. Desktop apps often don't see
the shell's `PATH`, so give the full path from `which nucladb-mcp`:

```json
{
  "mcpServers": {
    "nucladb": {
      "command": "/full/path/to/nucladb-mcp",
      "env": { "NUCLADB_ADDR": "localhost:9090", "NUCLADB_TENANT": "memory" }
    }
  }
}
```

### Tools

| Tool | Does | Notes |
|---|---|---|
| `add_texts(texts, metadata?)` | Stores up to 256 texts | The id is a hash of the text, so adding the same text again updates it instead of storing a copy. `metadata` goes on every text in the call; the key `text` is reserved |
| `search(query, top_k=5, filters?)` | Closest texts to `query` | `top_k` is 1 to 50. `filters` is key=value pairs that all have to match. `score` is a distance, so lower means closer |
| `get(id)` | One text and its metadata | `null` if the id isn't stored |
| `delete(id)` | Forgets one text | Deleting an unknown id is not an error |
| `count()` | How many texts are stored | |

`search`, `get` and `count` are marked read-only, and `delete` is marked
destructive, so clients that read those hints can skip the approval
prompt for lookups. When the server rejects a call, the agent sees the
reason (`nucladb: INVALID_ARGUMENT: ...` over gRPC, `nucladb: HTTP 400: ...`
over REST), not just "Error executing tool". A text over 12 KiB is refused
with a message to split it, since the server caps a vector's metadata at
16 KiB.

### Settings

All environment variables. `NUCLADB_ADDR`, `NUCLADB_TENANT`,
`NUCLADB_API_KEY`, `NUCLADB_TLS` and `NUCLADB_CA` are shared with the `nucladb` CLI:

| Variable | Default | |
|---|---|---|
| `NUCLADB_ADDR` | `localhost:9090` | gRPC address |
| `NUCLADB_URL` | none | REST base URL, e.g. `https://nucladb-demo.onrender.com`. When set, it is used instead of `NUCLADB_ADDR` |
| `NUCLADB_TENANT` | the `default` tenant | Created on first start if missing (needs an admin key) |
| `NUCLADB_API_KEY` | none | With a tenant-scoped key, the startup size check runs one search instead of listing tenants |
| `NUCLADB_TLS` | off | `1` to connect over TLS (gRPC only; for REST use an `https://` URL) |
| `NUCLADB_CA` | none | CA certificate file to trust instead of the system's, such as a cluster's `ca.pem`; turns TLS on (gRPC only) |
| `NUCLADB_ALLOW_INSECURE` | off | `1` to send the API key without TLS to a host other than this machine |
| `NUCLADB_MCP_MODEL` | `all-MiniLM-L6-v2` | Any sentence-transformers model. A different size needs a tenant made for it |

The `default` tenant takes the server's `-dim`, which is 128 unless you
set it, so it won't fit the model. Set `NUCLADB_TENANT` to a new name
instead.

## Regenerating the protobuf stubs

`nucladb/nucladb_pb2.py` and `nucladb/nucladb_pb2_grpc.py` are generated,
not hand-written; regenerate them after changing `proto/nucladb.proto`:

```
python -m grpc_tools.protoc -I ../../proto \
  --python_out=nucladb --grpc_python_out=nucladb --pyi_out=nucladb \
  ../../proto/nucladb.proto
```

`nucladb_pb2_grpc.py`'s generated `import nucladb_pb2` needs to stay a
relative import (`from . import nucladb_pb2`) for the package to import
correctly: the generator doesn't know it's producing a package, so fix
that line back up after regenerating.

## Tests

`tests/smoke_test.py` is a real end-to-end check, not a mock: it builds
the actual `nucladbd` Go binary, runs it as a subprocess, and drives it
through insert/batch_upsert/search/filter/delete via this package's own
`Client`, the same pattern `test/chaos/kill_test.go` uses on the Go
side. Run from a checkout with Go available:

```
python tests/smoke_test.py
python tests/mcp_test.py
```

`tests/mcp_test.py` does the same for `nucladb-mcp`: every tool, the
refusals, a server-side error reaching the agent, and the startup tenant
check, over gRPC and then over REST with a scoped key and a 10/s tenant. It swaps the real model for a stand-in that counts four words, so
it needs the `mcp` package but not torch or a model download.
