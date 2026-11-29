# Server reference

The details behind the [README](../README.md): how the server is put together, its HTTP API, keys, limits, tracing and the hosted demo.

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
`writeups/01-wal-then-snapshot.md` for what that durability guarantee
actually costs, measured.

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
4096 by default, and under half the tenant) is answered by scoring every match exactly, so a
selective filter still returns a full top-k instead of whatever the graph
walk happened to pass. A broader filter is applied during the graph walk,
which falls back to the exact scan when the matches are far from the
query and the walk would cost more.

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

## Tenants

Every collection is tenant-isolated: separate graph, WAL, and snapshot
files on disk per tenant, with independent storage quotas and rate
limits enforced before a request reaches the engine
(`internal/engine/store.go`). See `cli.md`'s multi-tenancy section.

## Tracing and metrics

Every gRPC call gets an OpenTelemetry trace span and is recorded into
Prometheus request-count/duration histograms; `/metrics` is served
alongside the REST API (and requires an admin key when API authentication is
enabled). Span export is off by default (a server that
serializes a span per RPC pays for it on the hot path whether or not
anyone reads the traces); set `OTEL_EXPORTER_OTLP_ENDPOINT` to send spans
to a collector, or `NUCLADB_TRACE_STDOUT=1` to pretty-print them to
stdout for local inspection.

## Hosted demo and Render

Running your own server or cluster, backups and limits:
[`docs/deploy.md`](deploy.md).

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
