# Fast similarity search

Source: [`internal/index/hnsw`](../../internal/index/hnsw)

## The problem

To find the 10 items closest to a question, the simple way is to measure
the distance to every stored item and keep the best 10. That is exact, but
the work grows with every item you add. At a million items, every search
does a million distance calculations.

## What NuclaDB does instead

It keeps the items in a graph called HNSW (Hierarchical Navigable Small
World). Every item is linked to a handful of nearby items. A few items also
sit on higher "express" layers with longer links, like highways above
local roads.

A search starts at the top, takes the long links to get roughly close,
then drops down a layer and keeps walking toward the question until no
neighbour is any closer. It only ever measures the items it walks past, so
it checks a small fraction of the collection.

The catch: it can miss a true match now and then. How often depends on how
hard you let it look.

## Admission under load

Each server defaults to limiting concurrent expensive local searches to
half of its configured Go CPU parallelism, with a minimum of one. Set
`-expensive-search-limit` to an explicit value from 1 to 127 to tune this
limit per server. Use 0 for the default. The upper bound leaves one slot
in the overall local admission limit for light work. Text and sparse
searches, requests with `ef_search > 128`, and requests with
`top_k > 32` use this limit. A full queue or a wait longer than one
second returns gRPC `RESOURCE_EXHAUSTED` or HTTP 429. Light searches
can enter independently of that queue. Cluster routing and local
execution retain their separate concurrency limits.

Each server runs at most 128 local searches at once, and at most 32 for
one tenant. In a cluster, each shard a server holds takes one of its
tenant's slots per search. A local search that finds no free slot waits
up to one second for one, then returns `RESOURCE_EXHAUSTED`. Routed
searches on the node a client called are refused at once instead of
waiting, so routers never wait on each other.

## How hard it looks: `ef_search`

`ef_search` is how many candidates the search keeps in mind while walking.
Higher means more right answers and slower searches. You can set it on
every search, so one app can trade speed for accuracy without restarting
anything.

Measured on 10,000 vectors over gRPC, single connection, median of 5 runs:

| ef_search | Right answers (recall@10) | Searches per second | Typical time per search |
|---|---|---|---|
| 10 | 93.5% | 8,490 | 0.11 ms |
| 20 | 97.7% | 8,221 | 0.11 ms |
| 50 | 99.6% | 7,155 | 0.13 ms |
| 100 | 99.8% | 5,642 | 0.17 ms |
| 200 | 100% | 4,199 | 0.23 ms |

Accuracy stops improving much after 50. Going from 50 to 200 adds 0.4% for
about 40% of the speed. For this data, 50 is the sensible default. Your data
may differ, so try a few values on your own vectors.

## Compared with Qdrant

Same machine, same data, both called over gRPC, with Qdrant held to one
segment so both search one graph per query
([`bench/results.md`](../../bench/results.md)):

| ef_search | NuclaDB searches/s | Qdrant searches/s | NuclaDB recall | Qdrant recall |
|---|---|---|---|---|
| 10 | 8,490 | 6,885 | 93.5% | 92.9% |
| 20 | 8,221 | 7,619 | 97.7% | 98.2% |
| 50 | 7,155 | 5,697 | 99.6% | 99.6% |
| 100 | 5,642 | 4,924 | 99.8% | 100% |
| 200 | 4,199 | 4,159 | 100% | 100% |

NuclaDB is faster at every setting, by 1 to 26%, at about the same
recall. With 100 queries per run these numbers are noisy: an earlier run
had Qdrant ahead from ef_search 100 up. NuclaDB uses 40 MB of memory
against Qdrant's 122 MB. Building the index takes 0.40 s for NuclaDB and
0.82 s for Qdrant.

At 1M vectors the gap is wider: 1.6 to 2.3 times Qdrant's searches per
second at the same recall ([benchmarks](../benchmarks.md)).

## Under load

With many clients at once (10,000 vectors, `ef_search` 100, 99% recall):

| Connections | Searches/s | Median time | Slowest 1% |
|---|---|---|---|
| 1 | 4,305 | 0.24 ms | 0.35 ms |
| 8 | 19,129 | 0.40 ms | 0.97 ms |
| 32 | 22,390 | 1.2 ms | 5.4 ms |
| 128 | 25,752 | 3.5 ms | 28.5 ms |

A one-minute run at 128 connections held 25,103 searches per second with
zero errors. Past about 32 connections, more clients mostly add waiting
time rather than throughput.

## Metadata

Each item's metadata is a set of keys with values of these types:

| Type | JSON | Python | CLI |
|---|---|---|---|
| string | `"search"` | `"search"` | `team=search` |
| number | `2024`, `0.5` | `2024`, `0.5` | `year:=2024` |
| bool | `true` | `True` | `draft:=true` |
| list of strings | `["go", "db"]` | `["go", "db"]` | `tags:='["go","db"]'` |

Nested objects and `null` are refused; flatten a nested field into a
dotted key such as `author.name`. Store a date as a number (Unix seconds)
to filter it by range. Metadata written before version 0.4 is all
strings and reads back unchanged.

Over gRPC, `metadata` stays a string map. A string travels as itself and
a typed value as the byte 0x1e, a type letter and the value: `n2024`,
`btrue`, or `l` followed by the list items separated by the byte 0x1f.
The Python client does this for you.

## Filters

You can limit a search to items whose metadata matches, for example only
`team = search` from 2024 onwards:

```sh
curl -s localhost:8080/v1/search -d '{"query":[1,0,0,0],"top_k":5,
  "where":[{"key":"team","op":"eq","value":"search"},
           {"key":"year","op":"gte","value":2024}]}'
```

A list matches `eq` and `in` when any of its items does, and `ne` and
`not_in` when none does, so `{"filters": {"tags": "db"}}` finds every item
tagged `db`. `eq` on a number compares its shortest form, so `5` and `5.0`
both match a stored 5. The range operators read strings that hold numbers
as numbers too, as before.

Operators: `eq`, `ne`, `in`, `not_in`, `gt`, `gte`, `lt`, `lte` and
`exists`. Every operator but `ne` and `not_in` is indexed: NuclaDB keeps
each key's values, the ids that have the key, and its distinct numbers in
sorted order, so it can count a filter's matches without looking at
every item. When a filter matches only a few items (4,096 or fewer by
default, set with `-exact-filter-limit`, and no more than half the
tenant), NuclaDB skips the graph and checks
each match directly, so a narrow filter still returns a full, exact top 10.
A broader filter is checked during the graph search: only matching items
fill the results, and the search keeps going through the others until it
has enough. If the matches sit far from the query, it switches to the
exact check once that becomes cheaper. On 80,000 clustered vectors with a
filter matching 4,896 of them away from the query, recall@10 is 1.000 at
every `ef` from the default up, at about 1 ms per search.

## Dropping weak matches: `max_score`

A search always returns its `top_k` closest items, even when none of them
is close. `max_score` drops every match scored above it, so a question
about something the collection doesn't hold comes back with fewer
results, or none:

```sh
curl -s localhost:8080/v1/search \
  -d '{"tenant_id": "docs", "query": [0.1, 0.2, 0.3], "top_k": 3, "max_score": 0.1}'
```

```json
{"matches":[{"id":"1","metadata":{"title":"hello"},"score":0},{"id":"3","metadata":{"title":"three"},"score":0.06686103}]}
```

The third item, at 0.55, is left out. Scores are distances, so the right
threshold depends on the metric and the embedding model: try a few
queries you know the answer to and look at the scores. The same field is
`max_score` in gRPC and Python and `-max-score` in the CLI. It filters
what the search found, so it never makes a search slower or return
items outside the `top_k` closest.

## Getting the vectors back: `with_vectors`

Matches carry their id, score and metadata. With `with_vectors` they
also carry the stored vector (`-with-vectors` in the CLI). For cosine
tenants that is the vector scaled to unit length:

```
$ nucladb-cli search 0.1,0.2,0.3 -tenant docs -k 2 -with-vectors
#  ID  SCORE     VECTOR                             METADATA
1  1   0.000000  [0.26726124 0.5345225 0.80178374]  title=hello
2  3   0.066861  [0.4364358 0.2182179 0.8728716]    title=three
```

## One result per document: `group_by`

When a document is split into chunks, the closest chunks often all come
from one document. `group_by` names a metadata key and returns the best
matches per value of it instead: up to `top_k` groups, best group first,
each with up to `group_size` matches (default 1, at most 100).

```
$ nucladb-cli search 0.1,0.2,0.3 -tenant docs -k 3
#  ID  SCORE     METADATA
1  1   0.000000  doc=guide.md
2  3   0.001094  doc=guide.md
3  2   0.005510  doc=guide.md
$ nucladb-cli search 0.1,0.2,0.3 -group-by doc -group-size 2 -k 3 -tenant docs
GROUP     ID  SCORE     METADATA
guide.md  1   0.000000  doc=guide.md
guide.md  3   0.001094  doc=guide.md
faq.md    4   0.066861  doc=faq.md
notes.md  5   0.551735  doc=notes.md
```

Over REST, `"group_by": "doc", "group_size": 2` in the search body returns
`"groups": [{"key": "guide.md", "matches": [...]}, ...]`. In Python,
`db.search_groups(query, "doc", group_size=2)` returns `(key, matches)`
pairs. It works with filters, keyword, sparse and hybrid search.

- Matches without the key are left out.
- A list value, such as tags, puts the match in each item's group.
- The search looks at up to 4 × `top_k` × `group_size` candidates (at
  least 50, at most 1,000). If a few groups hold most of them, fewer than
  `top_k` groups come back.

## Many searches or reads in one call

`SearchBatch` (REST `POST /v1/search:batch`) runs up to 100 searches,
each with its own query, tenant, filters and settings, and answers them
in order. If one fails, the call fails and the error names it:

```sh
curl -s localhost:8080/v1/search:batch -d '{"searches": [
  {"tenant_id": "docs", "query": [0.1, 0.2, 0.3], "top_k": 1},
  {"tenant_id": "docs", "query": [0.9, -0.1, 0.3], "top_k": 1}]}'
```

```json
{"results":[{"matches":[{"id":"1","metadata":{"title":"hello"},"score":0}]},{"matches":[{"id":"2","metadata":{"title":"world"},"score":0}]}]}
```

`GetBatch` (REST `POST /v1/vectors:get`, CLI `get 1 3 9`) reads up to
1,000 ids from one tenant. It returns the stored ones in request order
and lists the rest under `missing`:

```sh
curl -s localhost:8080/v1/vectors:get -d '{"tenant_id": "docs", "ids": ["2", "9"]}'
```

```json
{"missing":["9"],"vectors":[{"id":"2","metadata":{"title":"world"},"tenant_id":"docs","values":[0.94345635,-0.10482849,0.3144855]}]}
```

## Listing and deleting by filter

`List` takes the same `filters` as a search and pages through the
matching ids in order. Over REST it is `POST /v1/vectors:list`:

```sh
curl -s localhost:8080/v1/vectors:list -d '{"tenant_id": "docs",
  "where": [{"key": "year", "op": "gte", "value": 2024}], "page_size": 1}'
```

```json
{"ids":["1"],"next_page_token":"2"}
```

`DeleteByFilter` (REST `POST /v1/vectors:delete`, CLI `delete -where`)
deletes every vector matching all its filters and returns how many it
deleted. Without a filter it is refused:

```sh
curl -s localhost:8080/v1/vectors:delete -d '{"tenant_id": "docs", "filters": {"title": "world"}}'
```

```json
{"deleted":1}
```

An `eq`, `in`, `exists` or range filter goes straight to the matching
ids. A filter of only `ne` and `not_in` checks every vector in the
tenant. Each page of a filtered list repeats the match, so on large
tenants a page costs as much as the whole filter. In a cluster the delete runs on every shard; if one
shard fails the others may already have deleted their part, and running
it again is safe.

## Settings

| Flag | Default | What it changes |
|---|---|---|
| `-m` | 16 | Links per item. More links use more memory but make the graph easier to search |
| `-ef-construction` | 200 | How hard it looks when adding an item. Higher builds a better graph, more slowly |
| `ef_search` (per request) | 64, or top-k if larger | How hard each search looks, see above |
| `-metric` | cosine | How distance is measured: `cosine`, `l2` or `dot` |

More detail: [Tuning HNSW](../writeups/02-hnsw-ef-tuning.md).
