# NuclaDB Go client

A Go client for [NuclaDB](../README.md) over gRPC. It needs the Go
version in the repo's `go.mod` (1.26).

```sh
go get github.com/Rakshit-gen/nucladb/client
```

```go
package main

import (
	"context"
	"fmt"
	"log"

	"github.com/Rakshit-gen/nucladb/client"
)

func main() {
	ctx := context.Background()
	db, err := client.New("localhost:9090", client.WithTenant("docs"))
	if err != nil {
		log.Fatal(err)
	}
	defer db.Close()

	if err := db.CreateTenant(ctx, "docs", client.TenantOptions{Dim: 3}); err != nil {
		log.Fatal(err)
	}
	_, err = db.Upsert(ctx, []client.Vector{
		{ID: "1", Values: []float32{0.1, 0.2, 0.3}, Metadata: client.Metadata{"title": "hello", "year": 2024}},
		{ID: "2", Values: []float32{0.9, -0.1, 0.3}, Metadata: client.Metadata{"title": "world", "year": 2021}},
	})
	if err != nil {
		log.Fatal(err)
	}

	matches, err := db.Search(ctx, []float32{0.1, 0.2, 0.3}, client.SearchOptions{TopK: 2})
	if err != nil {
		log.Fatal(err)
	}
	for _, m := range matches {
		fmt.Printf("%s %.4f %v\n", m.ID, m.Score, m.Metadata)
	}

	recent, err := db.Search(ctx, []float32{0.1, 0.2, 0.3}, client.SearchOptions{
		Filters: []client.Filter{client.Gte("year", 2023)},
	})
	if err != nil {
		log.Fatal(err)
	}
	fmt.Println(len(recent), recent[0].ID)
}
```

```
1 0.0000 map[title:hello year:2024]
2 0.5517 map[title:world year:2021]
1 1
```

Scores are distances, so lower is closer and 0 is an exact match.

## What it covers

| Area | Methods |
|---|---|
| Vectors | `Insert`, `Upsert` (batches of `WithBatchSize`, default 100), `Get`, `GetMany`, `UpdateMetadata`, `Delete`, `DeleteWhere`, `List` (an `iter.Seq2`), `Count` |
| Search | `Search`, `SearchGroups`, `SearchBatch` |
| Tenants | `CreateTenant`, `ListTenants`, `DeleteTenant`, `SetQuota` |
| API keys | `CreateKey`, `ListKeys`, `RevokeKey` (admin key needed) |

- **Metadata** values are `string`, `bool`, any Go number or `[]string`.
  Numbers come back as `float64`, as with `encoding/json`.
- **Filters:** `Eq`, `Ne`, `In`, `NotIn`, `Gt`, `Gte`, `Lt`, `Lte` and
  `Exists`, passed in `SearchOptions.Filters`, `List` and `DeleteWhere`.
  All of them must match.
- **Other search types:**
  - `SearchOptions.TextQuery` is a keyword search ranked by BM25.
  - `SparseQuery` searches sparse vectors.
  - Either one alongside a query vector makes a hybrid search.
  - `VectorName` searches a [named vector](../docs/features/named-vectors.md).
  - Pass `nil` as the query vector for a keyword or sparse search alone.
- **Records:** a `Vector` can carry `Text`, `Sparse` and `Named` next to
  its `Values` and `Metadata`.
- **Missing ids:** `Get` returns `nil, nil` for an id that isn't stored.

## Options

```go
client.New(addr,
	client.WithTenant("docs"),         // every call uses this tenant
	client.WithAPIKey(key),            // sent as a Bearer token
	client.WithTLS(&tls.Config{}),     // TLS with the system roots; set RootCAs for a private CA
	client.WithBatchSize(500),
	client.WithDialOptions(opts...),   // any other gRPC dial option
)
```

`New` refuses to send an API key over plaintext to a host that isn't
local, unless you add `WithInsecureAPIKey()`. Deadlines and
cancellation come from the `context` you pass to each call. The client
doesn't retry: wrap calls yourself if you rate-limit tenants.

## Errors

Failed calls return a `*client.Error` with the gRPC `Code` and the
server's `Message`. Match it with `errors.Is`:

| Sentinel | Means |
|---|---|
| `ErrInvalidArgument` | malformed request: wrong vector size, bad filter |
| `ErrNotFound` | no such tenant or key |
| `ErrAlreadyExists` | |
| `ErrUnauthenticated` | no API key, or an unknown one |
| `ErrPermissionDenied` | the key doesn't cover this tenant |
| `ErrFailedPrecondition` | the tenant can't take this now; retrying won't help |
| `ErrQuotaExceeded` | the tenant is at its max vectors (also matches `ErrFailedPrecondition`) |
| `ErrRateLimited` | over the tenant's max QPS; retry after a moment |
| `ErrUnavailable` | server unreachable; a write may or may not have landed, and retrying is safe |

```go
if errors.Is(err, client.ErrQuotaExceeded) {
	// delete vectors or raise the quota
}
```
