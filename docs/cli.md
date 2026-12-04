# nucladb-cli command reference

`nucladb-cli` is a thin gRPC client for a running `nucladbd` server. Every
subcommand below was run against a real local server to produce the
example output, nothing here is invented.

## Connecting

The CLI talks to `localhost:9090` by default. Override with an environment
variable:

```
export NUCLADB_ADDR=localhost:9090
```

If the server runs with `-api-keys`, set the key to send with every call,
and set `NUCLADB_TLS=1` if it serves TLS (`-tls-cert`/`-tls-key`):

```
export NUCLADB_API_KEY=your-key
export NUCLADB_TLS=1
```

For a server whose certificate comes from your own CA, such as a
cluster's (see [Running NuclaDB](deploy.md)), point `NUCLADB_CA` at the
CA file instead; it turns TLS on:

```
export NUCLADB_CA=certs/ca.pem
```

Without a key, such a server answers `Unauthenticated`; with a key that
doesn't cover the tenant, `PermissionDenied`. Creating, listing,
deleting and re-quota'ing tenants needs an admin key.

## In five commands

```
$ nucladbd &                      # data goes to ./data, no flags needed
$ nucladb-cli insert 1 0.1,0.2,0.3 title=hello -tenant docs
created tenant "docs" for 3-number vectors (server's default metric and index)
inserted id=1
$ nucladb-cli insert 2 "[0.9, -0.1, 0.3]" title=world year=2025 -tenant docs
inserted id=2
$ nucladb-cli import more.jsonl -tenant docs
upserted 2 vectors
$ nucladb-cli search 0.1,0.2,0.3 -tenant docs -k 3
#  ID  SCORE     METADATA
1  1   0.000000  title=hello
2  3   0.074180
3  4   0.379909  title=four
```

Ids, vectors, names and metadata can go as plain arguments, and flags can
come anywhere on the line. The flag forms (`-id`, `-vector`, `-meta`,
`-file`) still work, so older scripts keep running. A vector is numbers
separated by commas or spaces, with or without brackets; quote it if it
has spaces or brackets. `-addr host:port` before the command overrides
`NUCLADB_ADDR` for one call.

## Tenants

A tenant is a separate collection: its own graph, log and snapshot files,
vector length, metric and index, invisible to every other tenant. Without
`-tenant`, commands use the reserved `default` tenant, whose vector length
is the server's `-dim` (128 unless set).

`insert` and `import` create a tenant that doesn't exist yet, sized for
the vector they're given, with the server's default metric and index. Use
`create-tenant` first when you want a different metric or index, or a
quota.

## `ping`

Checks that the server is reachable, via the standard gRPC health-checking
protocol (`grpc.health.v1.Health/Check`).

```
$ nucladb-cli ping
ok
```

## `create-tenant <name>`

| Flag           | Description                                             |
|----------------|------------------------------------------------------------|
| `-dim`         | Vector length (default: the server's `-dim`)               |
| `-metric`      | `cosine`, `l2` or `dot` (default: the server's `-metric`)  |
| `-index`       | `hnsw`, `sq8` or `pq` (default: the server's `-index`; `sq8` and `pq` need cosine or l2) |
| `-fsync`       | `always` (default) or `interval`; see [durability](features/durability.md#faster-single-writes) |
| `-max-vectors` | Storage quota: max vectors this tenant may hold (default: unlimited) |
| `-max-qps`     | Rate limit: max requests/sec for this tenant (default: unlimited)    |

Creating a name that already exists is an error.

```
$ nucladb-cli create-tenant images -dim 512 -metric l2 -index sq8 -max-vectors 1000000
created tenant "images": 512 dims, l2, sq8 index
```

## `insert <id> <vector> [key=value ...]`

Adds a vector, or replaces the one with the same id. An id is any
string up to 512 bytes, such as `42`, a UUID or `docs/intro.md#3`. Metadata goes as `key=value` arguments after the vector (or as
repeated `-meta key=value`). Use `key:=value` for a JSON value: a number
(`year:=2024`), a bool (`draft:=true`) or a list of strings
(`tags:='["go","db"]'`).

```
$ nucladb-cli insert 1 0.1,0.2,0.3 title=hello -tenant docs
inserted id=1
```

The same id in two tenants is two different vectors. `-text` stores
text for keyword search and `-sparse 3:1.5,9:0.5` a sparse vector; see
[keyword, sparse and hybrid search](features/keyword.md). `-named
title=1,0` (repeatable) stores a [named vector](features/named-vectors.md).

## `import <file>`

Adds many vectors from a file, or from stdin with `-`. The file is a JSON
array or JSON lines (one object per line):

```json
{"id": "3", "vector": [0.2, 0.2, 0.2]}
{"id": "4", "vector": [-0.5, 0.1, 0.9], "metadata": {"title": "four"}}
```

`values` works in place of `vector`. An item can also have `text`,
`sparse` (`{"indices": [3], "values": [0.5]}`) and `named_vectors`
(`{"title": [1, 0]}`), the same fields as in the REST API and in
`get -json`.

| Flag      | Description                                                   |
|-----------|------------------------------------------------------------------|
| `-tenant` | Tenant for items without their own `tenant_id`; created if missing |
| `-batch`  | Vectors per request (default 1000)                               |

```
$ nucladb-cli import more.jsonl -tenant docs
upserted 2 vectors

$ cat vectors.jsonl | nucladb-cli import - -tenant docs
```

Large files go in batches with a running count on stderr. If a batch
fails, the vectors before it stay written and the error says how many.
`batch-upsert` is the old name and still works.

## `search <vector>`

Finds the closest vectors. Lower score means closer, under the tenant's
metric: for `cosine` it is 1 minus the cosine similarity (0 to 2), for
`l2` the squared Euclidean distance (not its square root), and for `dot`
the dot product with its sign flipped, so a larger dot product scores
lower.

| Flag            | Description                                                   |
|-----------------|-----------------------------------------------------------------|
| `-k`, `-top-k`  | How many results (default `10`)                                 |
| `-ef`           | How hard to look: higher finds more true matches, slower (default: 64, or `top-k` if that is larger) |
| `-filter`       | `key=value` metadata the result must match; repeat for AND      |
| `-where`        | `key:op` or `key:op:value`, op one of `eq ne in not_in gt gte lt lte exists`; `in`/`not_in` take comma-separated values; repeatable |
| `-max-score`    | Drop matches scored above this, so a query with nothing close returns fewer than `-k`, or none |
| `-with-vectors` | Show each match's stored vector                                |
| `-text`         | Keyword query, ranked by BM25; with a vector, a hybrid search (the vector is then optional) |
| `-sparse`       | Sparse query as `index:value` pairs, e.g. `3:1,9:0.5`          |
| `-vector-name`  | Search the named vectors of this name instead of the main ones |
| `-group-by`     | Best matches per value of this metadata key; `-k` counts groups |
| `-group-size`   | Matches per group with `-group-by` (default 1)                 |
| `-tenant`       | Tenant (default: `default`)                                     |

```
$ nucladb-cli search 0.1,0.2,0.3 -tenant docs -max-score 0.1
#  ID  SCORE     METADATA
1  1   0.000000  title=hello
2  3   0.066861  title=three

$ nucladb-cli search 0.1,0.2,0.3 -tenant docs -where year:gte:2024
#  ID  SCORE     METADATA
1  2   0.551735  title=world year=2025

$ nucladb-cli search 0.1,0.2,0.3 -tenant docs -k 1 -json
[
  {
    "id": "1",
    "score": 0,
    "metadata": {
      "title": "hello"
    }
  }
]
```

`gt`, `gte`, `lt` and `lte` compare as numbers; a stored value that isn't
a number never matches them.

Filtering checks a key/value index first. If the filter matches at most
4096 vectors (the server's `-exact-filter-limit`) and at most half the
tenant, the search scores just those vectors and returns the exact nearest `top-k` among them. A broader
filter is checked during the graph search, so only matching vectors fill
the results and a higher `-ef` always means better recall. When the
matches sit far from the query, that search stops once it has cost as
much as an exact scan of the matches would, and the scan runs instead.
(`pq` tenants post-filter a widened search.)

## `get <id> [<id> ...]`, `update-metadata <id> [key=value ...]`, `list`, `count`

```
$ nucladb-cli get 2 -tenant docs
id:       2
vector:   [0.94345635 -0.10482849 0.3144855]
metadata: title=world year=2025

$ nucladb-cli get 1 3 9 -tenant docs
id:       1
vector:   [0.26726124 0.5345225 0.80178374]
metadata: title=hello

id:       3
vector:   [0.4364358 0.2182179 0.8728716]
metadata: title=three

not found: 9

$ nucladb-cli update-metadata 2 title=world year=2026 -tenant docs
updated id=2

$ nucladb-cli list -tenant docs
1
2
3

$ nucladb-cli count -tenant docs
4
```

Cosine tenants store vectors scaled to length 1, which is what `get`
shows. `update-metadata` replaces all of a vector's metadata and leaves
the vector alone. `list` prints ids in order, fetching `-page-size` at a
time (up to 1000). With `-where` or `-filter`, as in `search`, it prints
only the matching ids:

```
$ nucladb-cli list -tenant docs -where year:gte:2024
1
2
```

All four take `-tenant`.

## `tenants`, `set-quota <name>`, `delete-tenant <name>`

```
$ nucladb-cli tenants
TENANT   VECTORS  DIM  METRIC  INDEX  FSYNC   MAX VECTORS  MAX QPS
default  0        128  cosine  hnsw   always  -            -
docs     4        3    cosine  hnsw   always  -            -
images   0        512  l2      sq8    always  1000000      -

$ nucladb-cli set-quota images -max-vectors 2000000
set quota for "images"

$ nucladb-cli delete-tenant images
deleted tenant "images"
```

`delete-tenant` removes the tenant's files. The `default` tenant can't be
deleted. It also takes the tenant off every issued API key, and deletes
keys left with no tenants, so re-creating a tenant of the same name doesn't
hand its data to old keys.

## `create-key`, `keys`, `revoke-key <key-id>`

Issue API keys from a running server instead of editing a keys file. All
three need an admin key, and only work on a server that requires keys
(`-api-keys` or `NUCLADB_API_KEY`).

| Flag       | Description                                                          |
|------------|----------------------------------------------------------------------|
| `-name`    | Label shown by `keys`                                                |
| `-tenants` | Comma-separated tenants the key may use, `*` for all (required unless `-admin`) |
| `-admin`   | Admin key: can manage tenants and keys                               |
| `-ttl`     | Expire after this long, like `720h` (default: never)                 |

```
$ nucladb-cli create-key -name=ci -tenants=acme -ttl=720h
nk_qjq1MNTM1fPS-8_RkskFSHd9N7U2aYSJ
created key_ddd0ac962897ef9a; save the key above now, the server can't show it again

$ nucladb-cli keys
key_ddd0ac962897ef9a	name="ci"	tenants=acme	admin=false	created=2026-11-15T14:37:26Z	expires=2026-12-15T14:37:26Z

$ nucladb-cli revoke-key key_ddd0ac962897ef9a
revoked key_ddd0ac962897ef9a
```

The key goes to stdout and the note to stderr, so
`KEY=$(nucladb-cli create-key ...)` captures just the key. The server keeps
only a SHA-256 of each key, in `api_keys.json` in its data dir (or in a
bucket, with `NUCLADB_KEYS_S3_URL`; see the README), so a lost
key can't be recovered: revoke it and create another. Revoking takes effect
on the next request. To rotate a key, create the new one, switch your app
to it, then revoke the old one.

## `delete <id>`, `delete -where key:op:value`

```
$ nucladb-cli delete 4 -tenant docs
deleted id=4

$ nucladb-cli delete 99 -tenant docs
no vector with id=99

$ nucladb-cli delete -where year:lt:2024 -tenant docs
deleted 1 vector
```

With `-where` or `-filter` instead of an id, `delete` removes every
vector matching all of them, logged with one fsync. It needs at least one
filter, so there is no way to empty a tenant by accident; use
`delete-tenant` for that.

Deleting an id that doesn't exist is not an error: deletes are
idempotent, since replaying the log after a crash may apply the same
delete again. `-json` reports `"deleted": false` for it.

## When something goes wrong

Errors come with a line of advice where there's an obvious next step:

```
$ nucladb-cli insert 6 1,2,3
nucladb-cli: hnsw: vector dimension mismatch: this tenant's vectors have 128 numbers, got 3
  Every vector in a tenant has the same length. See each tenant's dim with
  "nucladb-cli tenants", or pass -tenant <new-name> to make one sized for this vector.

$ nucladb-cli serch 1,2,3
nucladb-cli: unknown command "serch"
Did you mean: search?
Run "nucladb-cli help" to see every command.

$ nucladb-cli -addr 127.0.0.1:1 ping
nucladb-cli: can't reach a server at 127.0.0.1:1.
  Start one with "nucladbd" (data goes to ./data),
  or try "nucladb-cli quickstart" for a throwaway one.
```

Exceeding a tenant's `-max-vectors` fails with
`tenant storage quota exceeded` (`FailedPrecondition`, HTTP 409): waiting
won't help, so delete vectors or raise the quota. Exceeding `-max-qps`
returns `ResourceExhausted` (HTTP 429 with `Retry-After: 1`) and a
"rate limit exceeded" message; retrying after a moment works. Each vector in a batch counts as one
request, so a tenant with `-max-qps=10` takes at most 10 vectors per batch;
a bigger batch fails with `InvalidArgument` because retrying it would never
succeed.

## REST equivalent

Every command above has a REST/JSON equivalent served by `nucladbd` on its
HTTP port (default `:8080`), documented inline in
`internal/api/gateway/gateway.go`. `tenant_id` is a JSON body field
on requests with a body (`insert`, `search`, the `PATCH`) or a
`?tenant_id=` query parameter on the rest. On `/v1/vectors:batch` it can go
at the top of the body, on each vector, or both; a vector's own wins:

```
POST   /v1/tenants               (CreateTenant)
GET    /v1/tenants               (ListTenants)
DELETE /v1/tenants/{id}          (DeleteTenant)
PUT    /v1/tenants/{id}/quota    (SetQuota)
POST   /v1/keys                  (CreateAPIKey: name, tenants, admin, ttl_seconds)
GET    /v1/keys                  (ListAPIKeys)
DELETE /v1/keys/{id}             (RevokeAPIKey)
POST   /v1/vectors               (Insert)
POST   /v1/vectors:batch         (BatchUpsert)
GET    /v1/vectors/{id}          (Get)
PATCH  /v1/vectors/{id}          (UpdateMetadata)
DELETE /v1/vectors/{id}          (Delete)
GET    /v1/vectors               (List, ?page_size=&page_token=)
GET    /v1/vectors:count         (Count)
POST   /v1/search                (Search, filters in "where")
POST   /v1/search:batch          (SearchBatch: {"searches": [...]}, up to 100)
POST   /v1/vectors:get           (GetBatch: {"ids": [...]}, up to 1000)
POST   /v1/vectors:list          (List with "filters" or "where", paged)
POST   /v1/vectors:delete        (DeleteByFilter: at least one filter)
```

Send the API key as `Authorization: Bearer <key>` or `X-API-Key: <key>`.

```
$ curl -s -X POST localhost:8080/v1/search -d '{"query":[1,0,0,0],"top_k":2}'
{"matches":[{"id":"3","score":2},{"id":"2","score":2,"metadata":{"team":"infra"}}]}
```

## Quotas across restarts

A tenant's quota (`-max-vectors` / `-max-qps`) is saved to `quota.json` in
the tenant's data directory when it is created, and read back when
`nucladbd` starts, so a restart keeps every tenant's limits. Tenants
created by older versions have no `quota.json` and come back unlimited.
