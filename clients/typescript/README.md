# NuclaDB TypeScript client

A client for [NuclaDB](../../README.md) over its REST API, with types. It
has no dependencies and uses the global `fetch`, so it runs on Node 18+,
Deno, Bun and in browsers.

It isn't on npm yet. Build it from this directory:

```sh
npm install && npm run build
```

and import `dist/index.js`, or `npm install /path/to/clients/typescript`.

```ts
import { Client } from "nucladb";

const db = new Client("http://localhost:8080", { tenantId: "docs" });
await db.createTenant("docs", { dim: 3 });

await db.upsert([
  { id: "1", values: [0.1, 0.2, 0.3], metadata: { title: "hello", year: 2024 } },
  { id: "2", values: [0.9, -0.1, 0.3], metadata: { title: "world", year: 2021 } },
]);

for (const m of await db.search([0.1, 0.2, 0.3], { topK: 2 })) {
  console.log(m.id, m.score.toFixed(4), m.metadata);
}

const recent = await db.search([0.1, 0.2, 0.3], {
  where: [{ key: "year", op: "gte", value: 2023 }],
});
console.log(recent.map((m) => m.id));
```

```
1 0.0000 { title: 'hello', year: 2024 }
2 0.5517 { title: 'world', year: 2021 }
[ '1' ]
```

Scores are distances, so lower is closer and 0 is an exact match.

## What it covers

| Area | Methods |
|---|---|
| Vectors | `insert`, `upsert` (batches of `batchSize`), `get`, `getMany`, `updateMetadata`, `delete`, `deleteWhere`, `list` (async iterator), `count` |
| Search | `search`, `searchGroups`, `searchBatch` |
| Tenants | `createTenant`, `listTenants`, `deleteTenant`, `setQuota` |
| API keys | `createKey`, `listKeys`, `revokeKey` (admin key needed) |

`search` takes `topK`, `efSearch`, `filters` (`{ team: "search" }`),
`where` (`[{ key, op, value }]` with `eq`, `ne`, `in`, `not_in`, `gt`,
`gte`, `lt`, `lte`, `exists`), `maxScore` and `withVectors`. It also
takes:

- `textQuery` for keyword search ranked by BM25;
- `sparseQuery` for sparse vectors;
- both with a query vector for hybrid search;
- `vectorName` to search a [named vector](../../docs/features/named-vectors.md).

Pass `null` as the query vector for a keyword or sparse search alone.

A vector can carry `text`, `sparse` and `namedVectors` next to its
`values` and `metadata`.

## Options and errors

```ts
new Client(url, {
  tenantId: "docs",   // every call uses this tenant
  apiKey: "...",      // sent as a Bearer token
  timeoutMs: 60_000,
  batchSize: 100,     // vectors per upsert request
  retries: 30,        // retries after a 429, waiting for Retry-After
});
```

Failures throw a subclass of `NucladbError`, which carries the server's
`code` and the HTTP `status`:

| Class | Code | Means |
|---|---|---|
| `InvalidArgumentError` | `INVALID_ARGUMENT` | malformed request: wrong vector size, bad filter |
| `NotFoundError` | `NOT_FOUND` | no such tenant, id or key |
| `AlreadyExistsError` | `ALREADY_EXISTS` | |
| `UnauthenticatedError` | `UNAUTHENTICATED` | no API key, or an unknown one |
| `PermissionDeniedError` | `PERMISSION_DENIED` | the key doesn't cover this tenant |
| `FailedPreconditionError` | `FAILED_PRECONDITION` | the tenant can't take this now; retrying won't help |
| `QuotaExceededError` | `FAILED_PRECONDITION` | the tenant is at `maxVectors` (a `FailedPreconditionError`) |
| `RateLimitedError` | `RESOURCE_EXHAUSTED` | over `maxQps` after every retry |
| `UnavailableError` | `UNAVAILABLE` | server unreachable (status 503); a write may or may not have landed, and retrying is safe |

```ts
try {
  await db.insert({ id: "1", values: [0.1, 0.2, 0.3] });
} catch (e) {
  if (e instanceof QuotaExceededError) { /* delete vectors or raise the quota */ }
}
```

## TLS and API keys

Use an `https://` URL for TLS. On Node, trust a private CA with
`NODE_EXTRA_CA_CERTS=ca.pem`. The client refuses to send an API key
over plain `http://` to a host that isn't local, unless you pass
`allowInsecure: true`.

## Tests

`npm test` builds the client and runs it against a real `nucladbd`,
found on `PATH` or named by `NUCLADB_BIN`.
