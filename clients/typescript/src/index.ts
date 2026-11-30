// NuclaDB client for TypeScript and JavaScript, over the REST API.
// No dependencies: it uses the global fetch of Node 18+, Deno, Bun and
// browsers.

export type MetadataValue = string | number | boolean | string[];
export type Metadata = Record<string, MetadataValue>;

export interface SparseVector {
  indices: number[];
  values: number[];
}

export interface VectorInput {
  id: string;
  values: number[];
  metadata?: Metadata;
  /** Text for keyword (BM25) search. */
  text?: string;
  sparse?: SparseVector;
  /** More vectors under names, searched with `vectorName`. */
  namedVectors?: Record<string, number[]>;
}

export interface StoredVector {
  id: string;
  values: number[];
  metadata: Metadata;
  text: string;
  sparse?: SparseVector;
  namedVectors: Record<string, number[]>;
}

export interface Match {
  id: string;
  /** A distance: lower is closer. Keyword, sparse and hybrid scores are negated. */
  score: number;
  metadata: Metadata;
  /** Only with `withVectors`. */
  values?: number[];
}

export interface Group {
  key: string;
  matches: Match[];
}

export type FilterOp = "eq" | "ne" | "in" | "not_in" | "gt" | "gte" | "lt" | "lte" | "exists";

export interface Where {
  key: string;
  op: FilterOp;
  value?: MetadataValue;
  values?: MetadataValue[];
}

export interface FilterOptions {
  /** key: value pairs that must all match. */
  filters?: Record<string, MetadataValue>;
  /** Conditions with an operator, such as `{ key: "year", op: "gte", value: 2024 }`. */
  where?: Where[];
}

export interface SearchOptions extends FilterOptions {
  topK?: number;
  efSearch?: number;
  maxScore?: number;
  withVectors?: boolean;
  /** Keyword query, ranked by BM25. With a query vector too, a hybrid search. */
  textQuery?: string;
  sparseQuery?: SparseVector;
  /** Search the named vectors of this name instead of the main ones. */
  vectorName?: string;
}

export interface TenantOptions {
  dim?: number;
  metric?: "cosine" | "l2" | "dot";
  index?: "hnsw" | "sq8" | "pq";
  fsync?: "always" | "interval";
  maxVectors?: number;
  maxQps?: number;
}

export interface Tenant {
  tenantId: string;
  vectorCount: number;
  dim: number;
  metric: string;
  index: string;
  fsync: string;
  maxVectors: number;
  maxQps: number;
  openError: string;
}

export interface APIKeyInfo {
  id: string;
  name: string;
  tenants: string[];
  admin: boolean;
  createdUnix: number;
  expiresUnix: number;
}

export interface ClientOptions {
  /** Tenant every call uses; the server's default tenant when empty. */
  tenantId?: string;
  apiKey?: string;
  /** Per-request timeout in milliseconds. Default 60000. */
  timeoutMs?: number;
  /** Vectors per request in upsert. A rate-limited tenant counts each one. Default 100. */
  batchSize?: number;
  /** Retries after a 429 (rate limited), waiting for Retry-After. Default 30. */
  retries?: number;
  /** Send an API key over plain http to a non-local host. */
  allowInsecure?: boolean;
  fetch?: typeof fetch;
}

/** An error the server returned, or UNAVAILABLE when it couldn't be reached. */
export class NucladbError extends Error {
  constructor(
    message: string,
    /** gRPC-style code, such as NOT_FOUND or INVALID_ARGUMENT. */
    readonly code: string,
    /** HTTP status; 503 when the server couldn't be reached. */
    readonly status: number,
    /** Per-request batch outcome when supplied by the server. */
    readonly batchOutcome?: Readonly<Record<string, string>>,
  ) {
    super(message);
    this.name = new.target.name;
  }
}

/** The request was malformed: wrong vector size, bad filter, and so on. */
export class InvalidArgumentError extends NucladbError {}
/** The tenant, id or key doesn't exist. */
export class NotFoundError extends NucladbError {}
export class AlreadyExistsError extends NucladbError {}
/** No API key, or one the server doesn't know. */
export class UnauthenticatedError extends NucladbError {}
/** The key doesn't cover this tenant, or isn't an admin key. */
export class PermissionDeniedError extends NucladbError {}
/** The tenant can't take this request in its current state; retrying won't help. */
export class FailedPreconditionError extends NucladbError {}
/** The tenant is at its maxVectors; delete vectors or raise the quota. */
export class QuotaExceededError extends FailedPreconditionError {}
/** The tenant is over its maxQps and the client ran out of retries. */
export class RateLimitedError extends NucladbError {}
/**
 * The server, or the part of a cluster holding the data, can't be reached.
 * A write's outcome is unknown; check the outcome before retrying.
 */
export class UnavailableError extends NucladbError {}

const byCode: Record<string, typeof NucladbError> = {
  INVALID_ARGUMENT: InvalidArgumentError,
  NOT_FOUND: NotFoundError,
  ALREADY_EXISTS: AlreadyExistsError,
  UNAUTHENTICATED: UnauthenticatedError,
  PERMISSION_DENIED: PermissionDeniedError,
  FAILED_PRECONDITION: FailedPreconditionError,
  RESOURCE_EXHAUSTED: RateLimitedError,
  UNAVAILABLE: UnavailableError,
};

/** The NucladbError subclass for a server error code. */
export function errorFor(
  code: string,
  message: string,
  status: number,
  batchOutcome?: Readonly<Record<string, string>>,
): NucladbError {
  let cls = byCode[code] ?? NucladbError;
  if (cls === FailedPreconditionError && message.includes("quota")) cls = QuotaExceededError;
  return new cls(message, code, status, batchOutcome);
}

const httpCodes: Record<number, string> = {
  400: "INVALID_ARGUMENT",
  401: "UNAUTHENTICATED",
  403: "PERMISSION_DENIED",
  404: "NOT_FOUND",
  409: "FAILED_PRECONDITION",
  413: "INVALID_ARGUMENT",
  429: "RESOURCE_EXHAUSTED",
  503: "UNAVAILABLE",
};

function isLocal(host: string): boolean {
  const h = host.replace(/:\d+$/, "").replace(/^\[|\]$/g, "");
  return h === "localhost" || h === "::1" || h.startsWith("127.");
}

type Body = Record<string, unknown>;

export class Client {
  readonly url: string;
  readonly tenantId: string;
  private readonly headers: Record<string, string>;
  private readonly timeoutMs: number;
  private readonly batchSize: number;
  private readonly retries: number;
  private readonly fetch: typeof fetch;

  constructor(url: string, opts: ClientOptions = {}) {
    let end = url.length;
    while (end > 0 && url[end - 1] === "/") end--;
    this.url = url.slice(0, end);
    this.tenantId = opts.tenantId ?? "";
    this.timeoutMs = opts.timeoutMs ?? 60_000;
    this.batchSize = Math.max(1, opts.batchSize ?? 100);
    this.retries = opts.retries ?? 30;
    this.fetch = opts.fetch ?? globalThis.fetch;
    this.headers = { "Content-Type": "application/json" };
    if (opts.apiKey) {
      this.headers.Authorization = "Bearer " + opts.apiKey;
      const u = new URL(this.url);
      if (u.protocol === "http:" && !isLocal(u.host) && !opts.allowInsecure) {
        throw new Error(
          `refusing to send an API key to ${this.url} without TLS; anyone on the path could read it. ` +
            "Use an https:// URL, or allowInsecure: true on a network you trust.",
        );
      }
    }
  }

  // Tenants

  async createTenant(tenantId: string, opts: TenantOptions = {}): Promise<void> {
    await this.call("POST", "/v1/tenants", {
      tenant_id: tenantId,
      dim: opts.dim,
      metric: opts.metric,
      index: opts.index,
      fsync: opts.fsync,
      max_vectors: opts.maxVectors,
      max_qps: opts.maxQps,
    });
  }

  async listTenants(): Promise<Tenant[]> {
    const resp = await this.call("GET", "/v1/tenants");
    return ((resp.tenants as Body[]) ?? []).map((t) => {
      const quota = (t.quota as Body) ?? {};
      return {
        tenantId: String(t.tenant_id ?? ""),
        vectorCount: Number(t.vector_count ?? 0),
        dim: Number(t.dim ?? 0),
        metric: String(t.metric ?? ""),
        index: String(t.index ?? ""),
        fsync: String(t.fsync ?? ""),
        maxVectors: Number(quota.max_vectors ?? 0),
        maxQps: Number(quota.max_qps ?? 0),
        openError: String(t.open_error ?? ""),
      };
    });
  }

  async deleteTenant(tenantId: string): Promise<void> {
    await this.call("DELETE", "/v1/tenants/" + encodeURIComponent(tenantId));
  }

  async setQuota(tenantId: string, quota: { maxVectors?: number; maxQps?: number }): Promise<void> {
    await this.call("PUT", `/v1/tenants/${encodeURIComponent(tenantId)}/quota`, {
      max_vectors: quota.maxVectors,
      max_qps: quota.maxQps,
    });
  }

  // Vectors

  async insert(vector: VectorInput): Promise<string> {
    const resp = await this.call("POST", "/v1/vectors", { ...vectorBody(vector), ...this.tenant() });
    return String(resp.id ?? vector.id);
  }

  /** Inserts or replaces vectors, batchSize per request. Returns how many were written. */
  async upsert(vectors: VectorInput[]): Promise<number> {
    let n = 0;
    for (let i = 0; i < vectors.length; i += this.batchSize) {
      const batch = vectors.slice(i, i + this.batchSize).map((v) => ({ ...vectorBody(v), ...this.tenant() }));
      const resp = await this.call("POST", "/v1/vectors:batch", { vectors: batch });
      n += Number(resp.upserted ?? 0);
    }
    return n;
  }

  /** The stored vector, or null when id isn't stored. */
  async get(id: string): Promise<StoredVector | null> {
    try {
      const resp = await this.call("GET", "/v1/vectors/" + encodeURIComponent(id), undefined, this.tenant());
      return stored(resp.vector as Body);
    } catch (e) {
      if (e instanceof NotFoundError && !e.message.includes("tenant not found")) {
        return null;
      }
      throw e;
    }
  }

  /** Up to 1000 ids in one call. Ids that aren't stored are left out. */
  async getMany(ids: string[]): Promise<Map<string, StoredVector>> {
    const resp = await this.call("POST", "/v1/vectors:get", { ids, ...this.tenant() });
    const out = new Map<string, StoredVector>();
    for (const v of (resp.vectors as Body[]) ?? []) {
      const s = stored(v);
      out.set(s.id, s);
    }
    return out;
  }

  /** Replaces id's metadata. Text, sparse and named vectors are kept. */
  async updateMetadata(id: string, metadata: Metadata): Promise<void> {
    await this.call("PATCH", "/v1/vectors/" + encodeURIComponent(id), { metadata, ...this.tenant() });
  }

  /** Whether id was stored. */
  async delete(id: string): Promise<boolean> {
    const resp = await this.call("DELETE", "/v1/vectors/" + encodeURIComponent(id), undefined, this.tenant());
    return Boolean(resp.deleted);
  }

  /** Deletes every vector matching the filters (at least one). Returns how many. */
  async deleteWhere(opts: FilterOptions): Promise<number> {
    const resp = await this.call("POST", "/v1/vectors:delete", { ...filterBody(opts), ...this.tenant() });
    return Number(resp.deleted ?? 0);
  }

  /** Every stored id, or with filters only the matching ones, a page at a time. */
  async *list(opts: FilterOptions & { pageSize?: number } = {}): AsyncGenerator<string> {
    const filtered = Boolean(opts.filters || opts.where?.length);
    let token = "";
    do {
      const resp = filtered
        ? await this.call("POST", "/v1/vectors:list", {
            ...filterBody(opts),
            page_size: opts.pageSize,
            page_token: token || undefined,
            ...this.tenant(),
          })
        : await this.call("GET", "/v1/vectors", undefined, {
            ...this.tenant(),
            ...(opts.pageSize ? { page_size: String(opts.pageSize) } : {}),
            ...(token ? { page_token: token } : {}),
          });
      yield* (resp.ids as string[]) ?? [];
      token = String(resp.next_page_token ?? "");
    } while (token);
  }

  async count(): Promise<number> {
    const resp = await this.call("GET", "/v1/vectors:count", undefined, this.tenant());
    return Number(resp.count ?? 0);
  }

  // Search

  /** query may be null for a keyword or sparse search alone. */
  async search(query: number[] | null, opts: SearchOptions = {}): Promise<Match[]> {
    const resp = await this.call("POST", "/v1/search", this.searchBody(query, opts));
    return matches(resp);
  }

  /** The best matches per value of the metadata key groupBy; topK counts groups. */
  async searchGroups(
    query: number[] | null,
    groupBy: string,
    opts: SearchOptions & { groupSize?: number } = {},
  ): Promise<Group[]> {
    const body = { ...this.searchBody(query, opts), group_by: groupBy, group_size: opts.groupSize };
    const resp = await this.call("POST", "/v1/search", body);
    return ((resp.groups as Body[]) ?? []).map((g) => ({ key: String(g.key), matches: matches(g) }));
  }

  /** Up to 100 searches in one call. */
  async searchBatch(searches: (SearchOptions & { query: number[] | null })[]): Promise<Match[][]> {
    const resp = await this.call("POST", "/v1/search:batch", {
      searches: searches.map((s) => this.searchBody(s.query, s)),
    });
    return ((resp.results as Body[]) ?? []).map(matches);
  }

  // API keys (admin key required)

  /** Returns the new key, shown only this once, and its details. */
  async createKey(opts: { name?: string; tenants?: string[]; admin?: boolean; ttlSeconds?: number } = {}) {
    const resp = await this.call("POST", "/v1/keys", {
      name: opts.name,
      tenants: opts.tenants,
      admin: opts.admin,
      ttl_seconds: opts.ttlSeconds,
    });
    return { key: String(resp.key), info: keyInfo(resp.info as Body) };
  }

  async listKeys(): Promise<APIKeyInfo[]> {
    const resp = await this.call("GET", "/v1/keys");
    return ((resp.keys as Body[]) ?? []).map(keyInfo);
  }

  async revokeKey(id: string): Promise<void> {
    await this.call("DELETE", "/v1/keys/" + encodeURIComponent(id));
  }

  private tenant(): Record<string, string> {
    return this.tenantId ? { tenant_id: this.tenantId } : {};
  }

  private searchBody(query: number[] | null, opts: SearchOptions): Body {
    return {
      query: query ?? [],
      top_k: opts.topK ?? 10,
      ef_search: opts.efSearch,
      max_score: opts.maxScore,
      with_vectors: opts.withVectors,
      text_query: opts.textQuery,
      sparse_query: opts.sparseQuery,
      vector_name: opts.vectorName,
      ...filterBody(opts),
      ...this.tenant(),
    };
  }

  private async call(method: string, path: string, body?: Body, query?: Record<string, string>): Promise<Body> {
    let url = this.url + path;
    if (query && Object.keys(query).length) {
      url += "?" + new URLSearchParams(query).toString();
    }
    const payload = body === undefined ? undefined : JSON.stringify(body);
    for (let attempt = 0; ; attempt++) {
      let resp: Response;
      try {
        resp = await this.fetch(url, {
          method,
          headers: this.headers,
          body: payload,
          signal: AbortSignal.timeout(this.timeoutMs),
        });
      } catch (e) {
        throw errorFor("UNAVAILABLE", `can't reach ${this.url}: ${(e as Error).message}`, 503);
      }
      const text = await resp.text();
      if (resp.ok) {
        return text ? (JSON.parse(text) as Body) : {};
      }
      // 429 is a rate limit and clears; a full quota is a 409 and doesn't.
      if (resp.status === 429 && attempt < this.retries) {
        const wait = Number(resp.headers.get("Retry-After"));
        const secs = Number.isFinite(wait) && wait > 0 ? Math.min(Math.max(wait, 0.1), 30) : 1;
        await new Promise((r) => setTimeout(r, secs * 1000));
        continue;
      }
      let message = text;
      let code = "";
      let outcome: Record<string, string> | undefined;
      try {
        const parsed = JSON.parse(text) as Body;
        message = String(parsed.error ?? text);
        code = String(parsed.code ?? "");
        if (parsed.batch_outcome && typeof parsed.batch_outcome === "object" && !Array.isArray(parsed.batch_outcome)) {
          outcome = Object.fromEntries(
            Object.entries(parsed.batch_outcome).filter((entry): entry is [string, string] => typeof entry[1] === "string"),
          );
        }
      } catch {
        // not JSON: keep the raw text
      }
      throw errorFor(code || httpCodes[resp.status] || "UNKNOWN", message, resp.status, outcome);
    }
  }
}

function vectorBody(v: VectorInput): Body {
  return {
    id: v.id,
    values: v.values,
    metadata: v.metadata,
    text: v.text,
    sparse: v.sparse,
    named_vectors: v.namedVectors,
  };
}

function filterBody(opts: FilterOptions): Body {
  return {
    filters: opts.filters,
    where: opts.where?.length ? opts.where : undefined,
  };
}

function matches(resp: Body): Match[] {
  return ((resp.matches as Body[]) ?? []).map((m) => {
    const out: Match = { id: String(m.id), score: Number(m.score ?? 0), metadata: (m.metadata as Metadata) ?? {} };
    if (m.values) out.values = m.values as number[];
    return out;
  });
}

function stored(v: Body): StoredVector {
  return {
    id: String(v.id),
    values: (v.values as number[]) ?? [],
    metadata: (v.metadata as Metadata) ?? {},
    text: String(v.text ?? ""),
    sparse: v.sparse as SparseVector | undefined,
    namedVectors: (v.named_vectors as Record<string, number[]>) ?? {},
  };
}

function keyInfo(k: Body = {}): APIKeyInfo {
  return {
    id: String(k.id ?? ""),
    name: String(k.name ?? ""),
    tenants: (k.tenants as string[]) ?? [],
    admin: Boolean(k.admin),
    createdUnix: Number(k.created_unix ?? 0),
    expiresUnix: Number(k.expires_unix ?? 0),
  };
}
