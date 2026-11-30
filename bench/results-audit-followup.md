# NuclaDB engineering follow-up after PR #3

Compared the v0.5.2 release commit `5cd9dcfaaf6b07759ce5e493efa732a583aa32ea` with the PR #3 merge commit `5bd9b5333b17e750fbe3e18a30c30e38cdbec548`. Experiments ran on one arm64 macOS workstation using Go 1.26.11. Each server used `GOMAXPROCS=2`.

## Durable shard commit cost

Each version ran a three-process cluster with four shards and two copies per shard, 2,048 seed vectors of dimension 128, deterministic single upserts, round-robin routing across endpoints, and the default replica acknowledgement setting. Each cell had two eight-second runs with the version order reversed. Values are means of the two run-level measurements. Latency covers the REST call and response. Every measured upsert succeeded.

| Transport | Concurrent clients | Pre writes/s | Post writes/s | Throughput change | Pre p95 | Post p95 | Pre p99 | Post p99 |
|---|---:|---:|---:|---:|---:|---:|---:|---:|
| Direct loopback | 4 | 155.1 | 51.3 | -67% | 37.9 ms | 110.2 ms | 44.9 ms | 136.7 ms |
| Direct loopback | 12 | 193.9 | 64.2 | -67% | 103.0 ms | 297.0 ms | 122.6 ms | 346.3 ms |
| 5 ms replication relay | 4 | 179.2 | 44.2 | -75% | 30.2 ms | 116.6 ms | 33.6 ms | 144.7 ms |
| 5 ms replication relay | 12 | 193.3 | 75.8 | -61% | 96.2 ms | 265.5 ms | 117.3 ms | 333.3 ms |

The delayed case used identical listener-bind overrides on both disposable binaries. A userspace relay delayed each read chunk by 5 ms in either direction on replication and internal request connections. The Raft transport and public API stayed on direct loopback. Compare versions within a transport condition. These trials measure the cost of the entire change to the write path. Separating quorum fencing, replica prefix lookup, and Raft commit requires instrumentation.

## Failover

The merged commit passed three race-detector runs of the tests for no acknowledged write loss after node kill, recovery from loss of the only replica, refusal of unconfirmed reads, and failover linearizability.

Separate-machine evidence remains pending. The local test processes share one host and filesystem. The merging PR's Linux namespace job provides partition and restart evidence in a shared-host environment. [PR #3 namespace job](https://github.com/Rakshit-gen/NuclaDB/actions/runs/46291642020/job/141436347343)

## Cluster restore

| Vectors × dimensions | Archive size | Checkpoint creation | Copy | Integrity check and extraction | Start and count readiness | Verify | Total recovery |
|---|---:|---:|---:|---:|---:|---:|---:|
| 20,000 × 128 | 34.9 MiB | 0.13 s | 0.02 s | 0.15 s | 2.07 s | 4.56 s | **6.79 s** |
| 100,000 × 128 | 172.6 MiB | 0.33 s | 0.07 s | 0.34 s | 2.71 s | 28.64 s | **31.76 s** |

Recovery starts immediately before copying a pre-existing checkpoint and includes verification. The archive was copied to a separate directory on the same filesystem. On each endpoint, the verifier enumerated every vector ID, checked the count and restored key, and compared full contents for a seeded sample of 32 records at 20,000 vectors and 128 at 100,000 vectors. The 100,000-vector run also authenticated with the restored issued key at each endpoint. An earlier attempt to fetch all full records through all gateways was stopped after more than five minutes. The measured recovery times apply to paginated ID enumeration with full-record sampling.

## Query isolation

A single server held 23,000 vectors across three tenants. One tenant had a probe scheduled at 50 filtered queries per second. Two heavy phases added 40 hybrid-query workers using a broad filter, a common text term, `ef_search=1024`, and `top_k=80`, plus two ingestion and deletion workers. Each phase ran eight seconds. Probe throughput is the actual completed count within the phase.

| Background workload | Probe successes | Probe p95 | Probe p99 | Expensive requests rejected | Server CPU | Peak server RSS |
|---|---:|---:|---:|---:|---:|---:|
| idle | 400 | 2.08 ms | 3.98 ms | 0 | 5% | 70.5 MiB |
| one-heavy-tenant | 239 | 131.41 ms | 157.68 ms | 1,116 | 194% | 84.2 MiB |
| two-heavy-tenants | 98 | 194.01 ms | 259.72 ms | 0 | 193% | 85.1 MiB |
| idle | 400 | 2.08 ms | 2.26 ms | 0 | 5% | 85.1 MiB |

Two tenants together could saturate shared CPU without triggering the per-tenant request cap. A weighted process budget for high-`ef`, broad hybrid work and reserved capacity for cheap queries are candidates for one-at-a-time validation.

## Single-node RAG retrieval pilot

Indexed 349 chunks from 36 tracked Markdown documents with the locally cached all-MiniLM-L6-v2 model at revision `1110a243fdf4706b3f48f1d95db1a4f5529b4d41`. Ran 12 hand-written questions with document-scope filters and repeated them across 120 requests per phase. The churn phase re-embedded or replaced 34 chunks. Recall uses brute-force cosine top ten as the reference. Labeled source hit rate checks whether the hand-labeled source appeared in the top ten.

| Phase | Cosine recall@10 | Labeled source hit@10 | p99 | Errors |
|---|---:|---:|---:|---:|
| baseline | 100.0% | 91.7% | 4.62 ms | 0 |
| updated | 100.0% | 91.7% | 2.81 ms | 0 |
| rebuilt | 100.0% | 91.7% | 3.32 ms | 0 |

Rebuilding from the independently saved source JSONL, including offline re-embedding and reindexing, took 5.36 seconds. Rebuilt server RSS was 28.8 MiB. Every candidate set was below the 4,096 default exact-filter threshold. This small documentation corpus exercised filtered retrieval and source recovery. Approximate recall under a production-size index remains open.

## Adoption decision

The evidence supports further single-node testing with independently rebuildable data. Keep high-availability and mission-critical adoption gated on multi-host fault histories and recovery evidence at deployment size.

Follow-up work measured the effect of faster quorum fences and buffered proposals, then tuned heavy-query capacity against the 15 ms light-query target. [Write profile and isolation results](results-write-isolation.md) · [Expensive-search capacity sweep](results-search-capacity.md)

## v0.5.4 broader filtered retrieval

A local follow-up embedded 6,556 chunks from the `internal/`, `cmd/` and
`docs/` trees at `0c5e2f6` with the same pinned MiniLM model. Chunks used
48 words with a 23-word stride and skipped tails of 20 words or fewer.
The filter kept seven out of every eight records, giving 5,736 candidates
per query. That is above the default 4,096 threshold for starting with an
exact scan. The engine can still fall back to scanning when appropriate.

Each setting repeated the same 12 questions for 240 searches. The harness
compared the top ten against brute-force cosine scores for the filtered
set. In parallel, a writer ran 96 delete/reinsert pairs in the excluded
set, leaving the query ground truth stable. Both settings returned all
responses without request errors.

| ef | Recall@10 | p95 | p99 |
|---:|---:|---:|---:|
| 64 | 100% | 2.34 ms | 9.31 ms |
| 128 | 100% | 9.91 ms | 32.31 ms |

Embedding took 38.63 seconds. Initial ingest took 1.88 seconds and
reindexing from the cached embeddings took 1.88 seconds. The server
measured 44.5 MiB RSS after the probes. The pilot uses one small corpus,
12 distinct queries, and a shared test host. It does not estimate
production retrieval quality or latency.
