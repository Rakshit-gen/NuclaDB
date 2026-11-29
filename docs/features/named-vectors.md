# Named vectors

One record can hold more than one dense vector: say a body embedding as
its main vector and a title embedding, or an image and a caption
embedding from different models. Each extra vector has a name and is
searched on its own.

## Storing them

```
$ nucladb-cli insert 1 0.1,0.2,0.3 title=raft -named title=1,0 -tenant docs
$ nucladb-cli insert 2 0.9,-0.1,0.3 title=hnsw -named title=0,1 -tenant docs
$ nucladb-cli insert 3 0.2,0.1,0.4 title=wal -tenant docs
```

Over REST, `"named_vectors": {"title": [1, 0]}` in the vector body; in
Python, `insert(..., named_vectors={"title": [1, 0]})`. `get` returns
them:

```
$ nucladb-cli get 1 -tenant docs
id:       1
vector:   [0.26726124 0.5345225 0.80178374]
metadata: title=raft
title:    [1 0]
```

- Every record still needs its main vector; named ones are optional, and
  a record can have some names and not others (record 3 has none).
- All vectors under one name in a tenant have the same size, fixed by the
  first one stored. It can differ from the main vector's size.
- Names are 1 to 64 letters, digits, `_` or `-`, up to 8 per record.
- They use the tenant's metric and don't count toward the 16 KiB
  metadata limit.
- Replacing a record's metadata keeps its named vectors; inserting the id
  again replaces them.

## Searching them: `vector_name`

```
$ nucladb-cli search 0,1 -vector-name title -tenant docs
#  ID  SCORE     METADATA
1  2   0.000000  title=hnsw
2  1   1.000000  title=raft
```

Records without that name aren't candidates. Filters, `max_score`,
`group_by` and hybrid search with `text_query` or `sparse_query` work as
for the main vector, and `with_vectors` returns the named vector. Over
REST and in Python the field is `vector_name`.

## Limits

- Each name's graph is kept in memory only and rebuilt from the stored
  vectors when a tenant opens. With 20,000 records of 128 numbers plus a
  128-number named vector, opening took 792 ms instead of 20 ms (Apple
  M4). Expect restarts of large tenants with named vectors to take about
  as long as inserting those vectors did.
- Named vectors use the plain HNSW index even on an `sq8` or `pq` tenant.
- Two writes racing to store the very first vector under a new name with
  different sizes can both be accepted; the second is stored but not
  searchable. Writes after the first are checked.
