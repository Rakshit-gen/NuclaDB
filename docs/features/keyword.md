# Keyword, sparse and hybrid search

A dense vector finds items close in meaning, but it can miss an exact
word: a product code, an error message, a rare name. NuclaDB can also
store each vector's text and a sparse vector, and search those on their
own or together with the dense vector.

## Storing text and sparse vectors

Both are optional fields of a vector, next to its values and metadata:

```
$ nucladb-cli insert 1 0.1,0.2,0.3 title=raft -text "Raft elects a leader and replicates the log" -sparse 3:1.5,9:0.5 -tenant docs
$ nucladb-cli insert 2 0.9,-0.1,0.3 title=hnsw -text "HNSW builds a graph for nearest neighbour search" -sparse 9:2 -tenant docs
$ nucladb-cli insert 3 0.2,0.1,0.4 title=wal -text "A write-ahead log makes every write durable" -tenant docs
```

Over REST they are `"text"` and `"sparse": {"indices": [3, 9], "values":
[1.5, 0.5]}` in the vector body; in Python, `insert(..., text=...,
sparse={3: 1.5, 9: 0.5})`. `get` returns them. Replacing a vector's
metadata keeps them; inserting the id again replaces them.

- **Text** counts against the 16 KiB metadata limit, so it suits chunks
  of a document rather than whole books.
- **A sparse vector** has at most 1,024 nonzero entries, with distinct
  indices and finite values, and doesn't count toward the metadata
  limit. Zeros are dropped. Sparse vectors from models such as SPLADE
  fit this shape.

Every vector still needs its dense values; text and sparse vectors add
to it.

## Keyword search: `text_query`

Text is split into lowercase runs of letters and digits, and matches are
ranked by BM25 (k1 = 1.2, b = 0.75), the ranking most search engines use.
A word that appears in few texts counts for more, and a match in a short
text counts for more than one in a long text. Scores are minus the BM25
score, so lower is still better, as for distances:

```
$ nucladb-cli search -text "log" -tenant docs
#  ID  SCORE      METADATA
1  1   -0.470004  title=raft
2  3   -0.470004  title=wal
```

There is no stemming or stop-word list: `runs` doesn't match `running`.
Languages written without spaces, such as Chinese, come out as one word
per run of characters.

## Sparse search: `sparse_query`

Ranks by the dot product of the query with each stored sparse vector,
scored as minus the dot product. Items with no overlap, or a dot product
of zero or less, aren't returned:

```
$ nucladb-cli search -sparse 3:1,9:1 -tenant docs
#  ID  SCORE      METADATA
1  1   -2.000000  title=raft
2  2   -2.000000  title=hnsw
```

## Hybrid search

Give more than one of a dense query, `text_query` and `sparse_query` and
they run together. Each fetches more candidates than `top_k` (4 times as
many, at least 50), and the rankings are merged with reciprocal rank
fusion: a match ranked r-th in a list adds 1/(60 + r). Its score is
minus that sum:

```
$ nucladb-cli search 0.9,-0.1,0.3 -text "write log" -tenant docs -k 3
#  ID  SCORE      METADATA
1  3   -0.032522  title=wal
2  1   -0.032002  title=raft
3  2   -0.016393  title=hnsw
```

The dense query alone ranks `hnsw` first. The text query ranks `wal` and
`raft`, and `wal` is also second for the dense query, so it ends up on
top. Fusion uses ranks, not raw scores, so a BM25 score and a cosine
distance never have to be put on the same scale.

Filters, `max_score` and `with_vectors` work with every kind of search,
and a hybrid search counts as one request against the rate limit. In
REST and Python the fields are `text_query` and `sparse_query`; in
Python, `search(None, text_query="log")` runs a keyword search alone.

## Limits

- The word and sparse indexes are kept in memory and rebuilt from the
  stored data when a tenant opens. Each search scores every item sharing
  a word or index with the query; there is no early cut-off, so very
  common words on very large tenants are slower. This hasn't been
  benchmarked yet.
- In a cluster, a text search first asks every shard for its counts
  (texts, words, and how many texts hold each query word), then searches
  with the totals, so scores match one big index. That costs one more
  round trip per text search. Counted per shard instead, only 1 of 200
  test queries got the same top 10 across 4 shards of 1,000 texts.
