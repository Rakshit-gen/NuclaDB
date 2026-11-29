# What NuclaDB does

NuclaDB stores vectors (lists of numbers that describe text, images or
anything else) and finds the ones closest to a vector you ask about. Each
page below explains one part in plain words, shows how to use it, and gives
the measured numbers behind it.

| Part | In plain words | Running in the server today? |
|---|---|---|
| [Fast similarity search](search.md) | Finds the closest matches without checking every item | Yes |
| [Keyword, sparse and hybrid search](keyword.md) | Finds exact words with BM25, or sparse vectors, alone or mixed with meaning | Yes |
| [Named vectors](named-vectors.md) | Several embeddings per item, such as title and body, each searchable | Yes |
| [Crash-safe writes](durability.md) | Once it says OK, your data survives a crash or power cut | Yes |
| [Quick restarts](restarts.md) | Reloads from a saved file instead of starting over | Yes |
| [Many apps, one server](tenants.md) | Each app gets its own space, key and limits | Yes |
| [Works from any language](api.md) | gRPC, REST, a CLI, and Python, TypeScript and Go clients | Yes |
| [Memory for AI agents](mcp.md) | Lets Claude and other agents save and search notes | Yes, as a separate client |
| [Compression](compression.md) | Searches small codes instead of full vectors | Yes: `-index sq8`, half the memory at 1M at the same speed; `-index pq`, slower searches |
| [Multiple machines](cluster.md) | Splits one collection across several servers | Yes, over mutual TLS; tested on one machine so far |

## Where the numbers come from

Unless a page says otherwise, numbers were measured on an Apple M4 laptop
(10 cores, 16 GB) with the SIFT-small dataset: 10,000 vectors of 128
numbers each, plus 100 test searches with known correct answers. The
benchmark code lives in [`bench/`](../../bench) and the full results are in
[`bench/results.md`](../../bench/results.md),
[`bench/results-loadtest.md`](../../bench/results-loadtest.md) and
[`bench/results-cluster.md`](../../bench/results-cluster.md).

Two words come up a lot:

- **Recall** is the share of the true 10 closest matches a search found.
  0.99 means it found 99 of every 100.
- **QPS** is searches answered per second.
