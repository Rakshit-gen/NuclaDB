"""A thin, pythonic wrapper around the generated NuclaDB gRPC stubs.

Every data method maps 1:1 onto one RPC in proto/nucladb.proto — this
package adds ergonomics (a context manager, plain dicts/lists instead of
protobuf messages, keyword defaults matching the server's own), not new
behavior. See the Go CLI (cmd/nucladb-cli, docs/cli.md) for the same API
surface from the reference implementation's own side.
"""

from __future__ import annotations

from dataclasses import dataclass, field
from decimal import Decimal
from enum import IntEnum
from typing import Iterable

import grpc

from . import nucladb_pb2 as pb
from . import nucladb_pb2_grpc as pb_grpc
from .errors import NotFound, error_for


class DistanceMetric(IntEnum):
    UNSPECIFIED = pb.DISTANCE_METRIC_UNSPECIFIED
    COSINE = pb.DISTANCE_METRIC_COSINE
    L2 = pb.DISTANCE_METRIC_L2
    DOT = pb.DISTANCE_METRIC_DOT


_FILTER_OPS = {
    "eq": pb.FILTER_OP_EQ,
    "ne": pb.FILTER_OP_NE,
    "in": pb.FILTER_OP_IN,
    "not_in": pb.FILTER_OP_NOT_IN,
    "gt": pb.FILTER_OP_GT,
    "gte": pb.FILTER_OP_GTE,
    "lt": pb.FILTER_OP_LT,
    "lte": pb.FILTER_OP_LTE,
    "exists": pb.FILTER_OP_EXISTS,
}


@dataclass
class Tenant:
    id: str
    vector_count: int
    max_vectors: int
    max_qps: float
    dim: int
    metric: DistanceMetric
    index: str = "hnsw"
    # Set when the server couldn't open this tenant's files; its data calls
    # fail with FailedPrecondition until they are repaired.
    open_error: str = ""
    fsync: str = "always"

    @property
    def tenant_id(self) -> str:
        """The same as id, under the name the API uses."""
        return self.id


@dataclass
class APIKey:
    """An issued API key's details. The key itself is only ever returned
    by create_api_key."""

    id: str
    name: str
    tenants: list[str]
    admin: bool
    created_unix: int
    expires_unix: int  # 0: never


def _api_key(k) -> APIKey:
    return APIKey(
        id=k.id,
        name=k.name,
        tenants=list(k.tenants),
        admin=k.admin,
        created_unix=k.created_unix,
        expires_unix=k.expires_unix,
    )


# Over gRPC, a typed metadata value travels as a string: 0x1e, a type
# letter (n, b or l) and the value, with list items split by 0x1f. Plain
# strings travel as themselves. See Vector.metadata in nucladb.proto.
_MARK, _SEP = "\x1e", "\x1f"


def _num_text(x) -> str:
    """The server's canonical text for a number: 5 for 5.0, 0.1, 1e+21."""
    if isinstance(x, int):
        return str(x)
    if x != x or x in (float("inf"), float("-inf")):
        raise ValueError("metadata numbers must be finite")
    if abs(x) >= 1e21:
        return repr(x)
    t = format(Decimal(repr(x)), "f")
    return t.rstrip("0").rstrip(".") if "." in t else t


def _filter_text(v) -> str:
    if isinstance(v, bool):
        return "true" if v else "false"
    if isinstance(v, (int, float)):
        return _num_text(v)
    return str(v)


def _encode_meta(md: dict | None) -> dict[str, str]:
    out = {}
    for k, v in (md or {}).items():
        if isinstance(v, bool):
            out[k] = _MARK + "b" + ("true" if v else "false")
        elif isinstance(v, (int, float)):
            out[k] = _MARK + "n" + _num_text(v)
        elif isinstance(v, (list, tuple)):
            if not all(isinstance(i, str) and _MARK not in i and _SEP not in i for i in v):
                raise ValueError(f"metadata {k!r}: a list can only hold strings")
            out[k] = _MARK + "l" + _SEP.join(v)
        elif isinstance(v, str):
            if v.startswith(_MARK):
                raise ValueError(f"metadata {k!r}: a string can't start with 0x1e")
            out[k] = v
        else:
            raise ValueError(f"metadata {k!r}: {type(v).__name__} isn't a string, number, bool or list of strings")
    return out


def _decode_meta(md) -> dict:
    out = {}
    for k, v in md.items():
        if not v.startswith(_MARK) or len(v) < 2:
            out[k] = v
        elif v[1] == "n":
            body = v[2:]
            out[k] = float(body) if any(c in body for c in ".eE") else int(body)
        elif v[1] == "b":
            out[k] = v[2:] == "true"
        elif v[1] == "l":
            out[k] = v[2:].split(_SEP) if v[2:] else []
        else:
            out[k] = v  # a type this client doesn't know: left as stored
    return out


def _sparse(sv: dict | None):
    """{index: value} as a SparseVector, or None."""
    if not sv:
        return None
    return pb.SparseVector(indices=list(sv.keys()), values=list(sv.values()))


def _clauses(filters: dict | None, where: Iterable[tuple]) -> list:
    clauses = [pb.MetadataFilter(key=k, value=_filter_text(v)) for k, v in (filters or {}).items()]
    for key, op, *rest in where:
        if op not in _FILTER_OPS:
            raise ValueError(f"unknown filter op {op!r}")
        value = rest[0] if rest else None
        clause = pb.MetadataFilter(key=key, op=_FILTER_OPS[op])
        if isinstance(value, (list, tuple)):
            clause.values.extend(_filter_text(v) for v in value)
        elif value is not None:
            clause.value = _filter_text(value)
        clauses.append(clause)
    return clauses


def _matches(resp) -> list[ScoredVector]:
    return [
        ScoredVector(id=m.id, score=m.score, metadata=_decode_meta(m.metadata), values=list(m.values))
        for m in resp.matches
    ]


@dataclass
class Record:
    """Everything stored under one id, from get_record."""

    id: str
    values: list
    metadata: dict
    text: str = ""
    sparse: dict = field(default_factory=dict)
    named_vectors: dict = field(default_factory=dict)


@dataclass
class ScoredVector:
    id: str
    score: float
    metadata: dict
    values: list = field(default_factory=list)  # only with with_vectors


class _Defaults(grpc.UnaryUnaryClientInterceptor):
    """Adds the API key, if any, and a deadline to every call."""

    def __init__(self, key: str, timeout: float | None):
        self._metadata = (("authorization", "Bearer " + key),) if key else ()
        self._timeout = timeout

    def intercept_unary_unary(self, continuation, details, request):
        details = details._replace(
            metadata=tuple(details.metadata or ()) + self._metadata,
            timeout=details.timeout if details.timeout is not None else self._timeout,
        )
        outcome = continuation(details, request)
        if outcome.code() != grpc.StatusCode.OK:
            raise error_for(outcome.code().name, outcome.details() or "") from None
        return outcome


def _is_local(address: str) -> bool:
    host = address.rsplit(":", 1)[0].strip("[]")
    return host in ("localhost", "127.0.0.1", "::1") or address.startswith("unix:")


class Client:
    """A connection to one NuclaDB server. Use as a context manager:

        with Client("localhost:9090") as db:
            db.insert("v1", [0.1, 0.2, 0.3])
            db.search([0.1, 0.2, 0.3], top_k=5)
    """

    def __init__(
        self,
        address: str,
        tenant_id: str = "",
        api_key: str = "",
        tls: bool = False,
        timeout: float | None = 30,
        ca_file: str = "",
        allow_insecure: bool = False,
    ):
        """timeout is each call's deadline in seconds; None waits forever.
        ca_file trusts that CA certificate instead of the system's, such as a
        cluster's ca.pem, and turns TLS on. An API key is only sent without
        TLS to this machine, unless allow_insecure is set."""
        self.tenant_id = tenant_id
        if ca_file:
            with open(ca_file, "rb") as f:
                creds = grpc.ssl_channel_credentials(root_certificates=f.read())
            self.channel = grpc.secure_channel(address, creds)
        elif tls:
            self.channel = grpc.secure_channel(address, grpc.ssl_channel_credentials())
        else:
            if api_key and not _is_local(address) and not allow_insecure:
                raise ValueError(
                    f"refusing to send an API key to {address} without TLS; anyone on the path "
                    "could read it. Pass tls=True (or set NUCLADB_TLS=1), or allow_insecure=True "
                    "on a network you trust."
                )
            self.channel = grpc.insecure_channel(address)
        channel = grpc.intercept_channel(self.channel, _Defaults(api_key, timeout))
        self._stub = pb_grpc.NuclaDBStub(channel)

    def __enter__(self) -> "Client":
        return self

    def __exit__(self, *exc_info) -> None:
        self.close()

    def close(self) -> None:
        self.channel.close()

    def create_tenant(
        self,
        tenant_id: str,
        max_vectors: int = 0,
        max_qps: float = 0,
        dim: int = 0,
        metric: DistanceMetric = DistanceMetric.UNSPECIFIED,
        index: str = "",
        fsync: str = "",
    ) -> None:
        """dim, metric and index ("hnsw", "sq8" or "pq") default to the server's
        -dim, -metric and -index. fsync is "always" (the default) or
        "interval": faster single writes, but a machine crash can lose the
        last few milliseconds of them."""
        self._stub.CreateTenant(
            pb.CreateTenantRequest(
                tenant_id=tenant_id,
                quota=pb.TenantQuota(max_vectors=max_vectors, max_qps=max_qps),
                dim=dim,
                metric=int(metric),
                index=index,
                fsync=fsync,
            )
        )

    def list_tenants(self) -> list[Tenant]:
        resp = self._stub.ListTenants(pb.ListTenantsRequest())
        return [
            Tenant(
                id=t.tenant_id,
                vector_count=t.vector_count,
                max_vectors=t.quota.max_vectors,
                max_qps=t.quota.max_qps,
                dim=t.dim,
                metric=DistanceMetric(t.metric),
                index=t.index or "hnsw",
                open_error=t.open_error,
                fsync=t.fsync or "always",
            )
            for t in resp.tenants
        ]

    def delete_tenant(self, tenant_id: str) -> None:
        self._stub.DeleteTenant(pb.DeleteTenantRequest(tenant_id=tenant_id))

    def set_quota(self, tenant_id: str, max_vectors: int = 0, max_qps: float = 0) -> None:
        self._stub.SetQuota(
            pb.SetQuotaRequest(
                tenant_id=tenant_id,
                quota=pb.TenantQuota(max_vectors=max_vectors, max_qps=max_qps),
            )
        )

    def create_api_key(
        self,
        tenants: list[str] | None = None,
        name: str = "",
        admin: bool = False,
        ttl_seconds: int = 0,
    ) -> tuple[str, APIKey]:
        """Issues a key (needs an admin key) and returns it with its details.
        This is the only time the key is available; the server keeps a hash.
        ttl_seconds 0 means it never expires."""
        resp = self._stub.CreateAPIKey(
            pb.CreateAPIKeyRequest(
                name=name, tenants=tenants or [], admin=admin, ttl_seconds=ttl_seconds
            )
        )
        return resp.key, _api_key(resp.info)

    def list_api_keys(self) -> list[APIKey]:
        return [_api_key(k) for k in self._stub.ListAPIKeys(pb.ListAPIKeysRequest()).keys]

    def revoke_api_key(self, id: str) -> None:
        self._stub.RevokeAPIKey(pb.RevokeAPIKeyRequest(id=id))

    def insert(
        self,
        id: str,
        vector: list[float],
        metadata: dict | None = None,
        text: str = "",
        sparse: dict | None = None,
        named_vectors: dict | None = None,
    ) -> str:
        """text is for keyword search; sparse is {index: value};
        named_vectors is {name: vector}, searched with vector_name."""
        resp = self._stub.Insert(
            pb.InsertRequest(vector=self._vector(id, vector, metadata, text, sparse, named_vectors))
        )
        return resp.id

    def batch_upsert(
        self, vectors: Iterable[tuple[str, list[float], dict | None]]
    ) -> int:
        """vectors is an iterable of (id, vector, metadata) tuples, each
        optionally followed by text and a sparse {index: value} dict."""
        resp = self._stub.BatchUpsert(
            pb.BatchUpsertRequest(vectors=[self._vector(*item) for item in vectors])
        )
        return resp.upserted

    def delete(self, id: str) -> bool:
        # deletes are idempotent by design (see internal/engine/engine.go's
        # Delete doc comment) — deleting an unknown or already-deleted id
        # is not an error; deleted is False when there was nothing to delete.
        resp = self._stub.Delete(
            pb.DeleteRequest(id=id, tenant_id=self.tenant_id)
        )
        return resp.deleted

    def get(self, id: str) -> tuple[list[float], dict] | None:
        """Returns (vector, metadata), or None if id isn't stored."""
        try:
            resp = self._stub.Get(pb.GetRequest(id=id, tenant_id=self.tenant_id))
        except NotFound as e:
            if "tenant not found" not in e.message:
                return None
            raise
        return list(resp.vector.values), _decode_meta(resp.vector.metadata)

    def get_record(self, id: str) -> "Record | None":
        """Everything stored for id, or None if it isn't stored."""
        try:
            resp = self._stub.Get(pb.GetRequest(id=id, tenant_id=self.tenant_id))
        except NotFound as e:
            if "tenant not found" not in e.message:
                return None
            raise
        v = resp.vector
        return Record(
            id=v.id,
            values=list(v.values),
            metadata=_decode_meta(v.metadata),
            text=v.text,
            sparse=dict(zip(v.sparse.indices, v.sparse.values)),
            named_vectors={k: list(d.values) for k, d in v.named_vectors.items()},
        )

    def get_many(self, ids: Iterable[str]) -> dict[str, tuple[list[float], dict]]:
        """Fetches up to 1000 ids in one call: {id: (vector, metadata)} for
        the ones stored. Each id counts as one request against the
        tenant's rate limit."""
        resp = self._stub.GetBatch(pb.GetBatchRequest(ids=list(ids), tenant_id=self.tenant_id))
        return {v.id: (list(v.values), _decode_meta(v.metadata)) for v in resp.vectors}

    def update_metadata(self, id: str, metadata: dict) -> None:
        """Replaces id's metadata without touching its vector."""
        self._stub.UpdateMetadata(
            pb.UpdateMetadataRequest(id=id, metadata=_encode_meta(metadata), tenant_id=self.tenant_id)
        )

    def list(self, page_size: int = 0, filters: dict | None = None, where: Iterable[tuple] = ()) -> Iterable[str]:
        """Yields every stored id, or with filters and where (as in search)
        only the matching ones, fetching a page at a time."""
        clauses = _clauses(filters, where)
        token = ""
        while True:
            resp = self._stub.List(
                pb.ListRequest(tenant_id=self.tenant_id, page_token=token, page_size=page_size, filters=clauses)
            )
            yield from resp.ids
            token = resp.next_page_token
            if not token:
                return

    def delete_where(self, filters: dict | None = None, where: Iterable[tuple] = ()) -> int:
        """Deletes every vector matching all filters (as in search) and
        returns how many. At least one filter is required."""
        req = pb.DeleteByFilterRequest(tenant_id=self.tenant_id, filters=_clauses(filters, where))
        return self._stub.DeleteByFilter(req).deleted

    def count(self) -> int:
        return self._stub.Count(pb.CountRequest(tenant_id=self.tenant_id)).count

    def search(
        self,
        query: list[float],
        top_k: int = 10,
        metric: DistanceMetric = DistanceMetric.UNSPECIFIED,
        ef_search: int = 0,
        filters: dict | None = None,
        where: Iterable[tuple] = (),
        max_score: float | None = None,
        with_vectors: bool = False,
        text_query: str = "",
        sparse_query: dict | None = None,
        vector_name: str = "",
    ) -> list[ScoredVector]:
        """query is the dense vector; pass None (or []) for a text_query or
        sparse_query search alone. Giving more than one runs a hybrid
        search, fused by reciprocal rank. Scores stay lower-is-better: a
        text or sparse score is minus its BM25 score or dot product.
        vector_name searches the named vectors of that name with query.

        filters are key=value matches. where takes (key, op) or
        (key, op, value) tuples, op one of eq, ne, in, not_in, gt, gte, lt,
        lte, exists; value is a list for in and not_in. Every filter has
        to match. max_score drops matches scored above it (scores are
        distances, lower is closer), so a search can return fewer than
        top_k, or none. with_vectors fills each match's values."""
        req = self._search_request(query, top_k, metric, ef_search, filters, where, max_score, with_vectors, text_query, sparse_query, vector_name)
        return _matches(self._stub.Search(req))

    def search_groups(
        self, query: list[float] | None, group_by: str, group_size: int = 1, top_k: int = 10, **search_args
    ) -> list[tuple[str, list[ScoredVector]]]:
        """Up to top_k (key, matches) pairs: the best matches sharing a value
        of the metadata key group_by, up to group_size each, best group
        first. Takes search()'s other arguments."""
        req = self._search_request(query, top_k, **search_args)
        req.group_by, req.group_size = group_by, group_size
        return [(g.key, _matches(g)) for g in self._stub.Search(req).groups]

    def search_batch(self, searches: Iterable[dict]) -> list[list[ScoredVector]]:
        """Runs up to 100 searches in one call. Each is a dict of search()'s
        arguments, such as {"query": [...], "top_k": 5}; the result lists
        each one's matches in order."""
        reqs = [self._search_request(**s) for s in searches]
        resp = self._stub.SearchBatch(pb.SearchBatchRequest(searches=reqs))
        return [_matches(r) for r in resp.results]

    def _search_request(
        self,
        query: list[float],
        top_k: int = 10,
        metric: DistanceMetric = DistanceMetric.UNSPECIFIED,
        ef_search: int = 0,
        filters: dict | None = None,
        where: Iterable[tuple] = (),
        max_score: float | None = None,
        with_vectors: bool = False,
        text_query: str = "",
        sparse_query: dict | None = None,
        vector_name: str = "",
    ) -> "pb.SearchRequest":
        clauses = _clauses(filters, where)
        return pb.SearchRequest(
            query=query or [],
            text_query=text_query,
            sparse_query=_sparse(sparse_query),
            vector_name=vector_name,
            top_k=top_k,
            metric=int(metric),
            ef_search=ef_search,
            filters=clauses,
            tenant_id=self.tenant_id,
            max_score=max_score,
            with_vectors=with_vectors,
        )

    def _vector(
        self,
        id: str,
        values: list[float],
        metadata: dict | None,
        text: str = "",
        sparse: dict | None = None,
        named_vectors: dict | None = None,
    ) -> pb.Vector:
        return pb.Vector(
            id=id,
            values=values,
            metadata=_encode_meta(metadata),
            tenant_id=self.tenant_id,
            text=text,
            sparse=_sparse(sparse),
            named_vectors={k: pb.DenseVector(values=v) for k, v in (named_vectors or {}).items()},
        )
