"""The calls nucladb-mcp makes, over NuclaDB's REST/JSON API instead of
gRPC. Hosts like Render only expose one HTTP port, so a hosted server is
reachable over REST but not gRPC. Standard library only.

Methods match Client's, so code written against one works with the other.
"""

from __future__ import annotations

import json
import time
import urllib.error
import urllib.parse
import urllib.request
from typing import Iterable

from .client import DistanceMetric, Record, ScoredVector, Tenant, _is_local
from .errors import NotFound, RestError, error_for  # noqa: F401  (RestError re-exported)

_METRIC_NAMES = {
    DistanceMetric.UNSPECIFIED: "",
    DistanceMetric.COSINE: "cosine",
    DistanceMetric.L2: "l2",
    DistanceMetric.DOT: "dot",
}


_HTTP_CODES = {
    400: "INVALID_ARGUMENT", 401: "UNAUTHENTICATED", 403: "PERMISSION_DENIED", 404: "NOT_FOUND",
    409: "FAILED_PRECONDITION", 413: "INVALID_ARGUMENT", 429: "RESOURCE_EXHAUSTED", 503: "UNAVAILABLE",
}


def _retry_after(header: str | None) -> float:
    try:
        return min(max(float(header), 0.1), 30.0)
    except (TypeError, ValueError):
        return 1.0


def _metric(value) -> DistanceMetric:
    """Tenant listings name the metric ("cosine"); servers before 0.3 sent its number."""
    if isinstance(value, str):
        for metric, name in _METRIC_NAMES.items():
            if name == value:
                return metric
        return DistanceMetric.UNSPECIFIED
    return DistanceMetric(value)


class RestClient:
    """A NuclaDB server reached over REST, e.g. https://nucladb-demo.onrender.com.

    batch_upsert sends batch_size vectors per request, because a tenant
    with a rate limit counts every vector and refuses a batch bigger than
    its limit. When the server answers 429 (rate limited), a call waits for
    its Retry-After and tries again, up to retries times. Errors are
    raised as NucladbError subclasses (see nucladb.errors).
    """

    def __init__(
        self,
        url: str,
        tenant_id: str = "",
        api_key: str = "",
        timeout: float | None = 60,
        batch_size: int = 10,
        retries: int = 30,
        allow_insecure: bool = False,
    ):
        self.url = url.rstrip("/")
        self.tenant_id = tenant_id
        self.timeout = timeout
        self.batch_size = max(1, batch_size)
        self.retries = retries
        self._headers = {"Content-Type": "application/json"}
        if api_key:
            self._headers["Authorization"] = "Bearer " + api_key
            host = urllib.parse.urlsplit(self.url).netloc
            if self.url.startswith("http://") and not _is_local(host) and not allow_insecure:
                raise ValueError(
                    f"refusing to send an API key to {self.url} without TLS; anyone on the path "
                    "could read it. Use an https:// URL, or allow_insecure=True on a network you trust."
                )

    def __enter__(self) -> "RestClient":
        return self

    def __exit__(self, *exc_info) -> None:
        self.close()

    def close(self) -> None:
        pass

    def _call(self, method: str, path: str, body=None, query: dict | None = None) -> dict:
        url = self.url + path
        if query:
            url += "?" + urllib.parse.urlencode(query)
        data = None if body is None else json.dumps(body).encode()
        for attempt in range(self.retries + 1):
            req = urllib.request.Request(url, data=data, method=method, headers=self._headers)
            try:
                with urllib.request.urlopen(req, timeout=self.timeout) as resp:
                    text = resp.read()
                    return json.loads(text) if text else {}
            except urllib.error.HTTPError as e:
                text = e.read().decode(errors="replace")
                # 429 is a rate limit and clears; a full quota is a 409 and doesn't.
                if e.code == 429 and attempt < self.retries:
                    time.sleep(_retry_after(e.headers.get("Retry-After")))
                    continue
                try:
                    body = json.loads(text)
                    message, code = body.get("error", text), body.get("code", "")
                    batch_outcome = body.get("batch_outcome")
                except (ValueError, AttributeError):
                    message, code, batch_outcome = text, "", None
                error = error_for(code or _HTTP_CODES.get(e.code, "UNKNOWN"), message, e.code)
                if isinstance(batch_outcome, dict):
                    error.batch_outcome = batch_outcome
                raise error from None
            except urllib.error.URLError as e:
                raise error_for("UNAVAILABLE", f"can't reach {self.url}: {e.reason}", 503) from None
        raise AssertionError("unreachable")

    def _tenant(self) -> dict:
        return {"tenant_id": self.tenant_id} if self.tenant_id else {}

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
        body = {"tenant_id": tenant_id, "max_vectors": max_vectors, "max_qps": max_qps, "dim": dim}
        if _METRIC_NAMES[metric]:
            body["metric"] = _METRIC_NAMES[metric]
        if index:
            body["index"] = index
        if fsync:
            body["fsync"] = fsync
        self._call("POST", "/v1/tenants", body)

    def list_tenants(self) -> list[Tenant]:
        return [
            Tenant(
                id=t["tenant_id"],
                vector_count=t.get("vector_count", 0),
                max_vectors=t.get("quota", {}).get("max_vectors", 0),
                max_qps=t.get("quota", {}).get("max_qps", 0),
                dim=t.get("dim", 0),
                metric=_metric(t.get("metric", 0)),
                index=t.get("index") or "hnsw",
                open_error=t.get("open_error", ""),
                fsync=t.get("fsync") or "always",
            )
            for t in self._call("GET", "/v1/tenants").get("tenants", [])
        ]

    def batch_upsert(
        self, vectors: Iterable[tuple[str, list[float], dict | None]]
    ) -> int:
        """vectors is an iterable of (id, vector, metadata) tuples, each
        optionally followed by text and a sparse {index: value} dict."""
        items = [_vector_body(*item, **self._tenant()) for item in vectors]
        upserted = 0
        for i in range(0, len(items), self.batch_size):
            resp = self._call("POST", "/v1/vectors:batch", {"vectors": items[i : i + self.batch_size]})
            upserted += resp.get("upserted", 0)
        return upserted

    def delete(self, id: str) -> bool:
        path = "/v1/vectors/" + urllib.parse.quote(id, safe="")
        return self._call("DELETE", path, query=self._tenant()).get("deleted", False)

    def get(self, id: str) -> tuple[list[float], dict] | None:
        """Returns (vector, metadata), or None if id isn't stored."""
        path = "/v1/vectors/" + urllib.parse.quote(id, safe="")
        try:
            v = self._call("GET", path, query=self._tenant()).get("vector", {})
        except NotFound as e:
            if "tenant not found" in e.message:
                raise
            return None
        return v.get("values", []), v.get("metadata", {})

    def get_record(self, id: str) -> "Record | None":
        """As Client.get_record."""
        path = "/v1/vectors/" + urllib.parse.quote(id, safe="")
        try:
            v = self._call("GET", path, query=self._tenant()).get("vector", {})
        except NotFound as e:
            if "tenant not found" in e.message:
                raise
            return None
        sp = v.get("sparse") or {}
        return Record(
            id=v.get("id", id),
            values=v.get("values", []),
            metadata=v.get("metadata", {}),
            text=v.get("text", ""),
            sparse=dict(zip(sp.get("indices", []), sp.get("values", []))),
            named_vectors=v.get("named_vectors", {}),
        )

    def get_many(self, ids) -> dict:
        """Fetches up to 1000 ids in one call: {id: (vector, metadata)} for
        the ones stored."""
        resp = self._call("POST", "/v1/vectors:get", {"ids": list(ids), **self._tenant()})
        return {v["id"]: (v.get("values", []), v.get("metadata", {})) for v in resp.get("vectors", [])}

    def list(self, page_size: int = 0, filters: dict | None = None, where=()):
        """Yields every stored id, or with filters and where only the
        matching ones, a page at a time."""
        body = {**self._tenant(), **_filter_body(filters, where)}
        if page_size:
            body["page_size"] = page_size
        while True:
            resp = self._call("POST", "/v1/vectors:list", body)
            yield from resp.get("ids", [])
            body["page_token"] = resp.get("next_page_token", "")
            if not body["page_token"]:
                return

    def delete_where(self, filters: dict | None = None, where=()) -> int:
        """Deletes every vector matching all filters and returns how many.
        At least one filter is required."""
        resp = self._call("POST", "/v1/vectors:delete", {**self._tenant(), **_filter_body(filters, where)})
        return int(resp.get("deleted", 0))

    def count(self) -> int:
        return self._call("GET", "/v1/vectors:count", query=self._tenant()).get("count", 0)

    def search(
        self,
        query: list[float],
        top_k: int = 10,
        ef_search: int = 0,
        filters: dict | None = None,
        max_score: float | None = None,
        with_vectors: bool = False,
        text_query: str = "",
        sparse_query: dict | None = None,
        vector_name: str = "",
    ) -> list[ScoredVector]:
        """As Client.search; query may be None for a text or sparse search."""
        body = self._search_body(query, top_k, ef_search, filters, max_score, with_vectors, text_query, sparse_query, vector_name)
        return _rest_matches(self._call("POST", "/v1/search", body))

    def search_groups(
        self, query: list[float] | None, group_by: str, group_size: int = 1, top_k: int = 10, **search_args
    ) -> list[tuple[str, list[ScoredVector]]]:
        """As Client.search_groups."""
        body = self._search_body(query, top_k, **search_args)
        body.update(group_by=group_by, group_size=group_size)
        return [(g["key"], _rest_matches(g)) for g in self._call("POST", "/v1/search", body).get("groups", [])]

    def search_batch(self, searches) -> list[list[ScoredVector]]:
        """Runs up to 100 searches in one call; each is a dict of search()'s
        arguments."""
        body = {"searches": [self._search_body(**s) for s in searches]}
        return [_rest_matches(r) for r in self._call("POST", "/v1/search:batch", body).get("results", [])]

    def _search_body(
        self,
        query: list[float],
        top_k: int = 10,
        ef_search: int = 0,
        filters: dict | None = None,
        max_score: float | None = None,
        with_vectors: bool = False,
        text_query: str = "",
        sparse_query: dict | None = None,
        vector_name: str = "",
    ) -> dict:
        body = {"query": list(query or []), "top_k": top_k, **self._tenant()}
        if vector_name:
            body["vector_name"] = vector_name
        if text_query:
            body["text_query"] = text_query
        if sparse_query:
            body["sparse_query"] = _sparse_body(sparse_query)
        if ef_search:
            body["ef_search"] = ef_search
        if max_score is not None:
            body["max_score"] = max_score
        if with_vectors:
            body["with_vectors"] = True
        if filters:
            body["filters"] = filters
        return body


def _rest_matches(resp: dict) -> list[ScoredVector]:
    return [
        ScoredVector(id=m["id"], score=m.get("score", 0.0), metadata=m.get("metadata", {}), values=m.get("values", []))
        for m in resp.get("matches", [])
    ]


def _filter_body(filters: dict | None, where) -> dict:
    """filters and where as search takes them, in the REST body's form."""
    body = {}
    if filters:
        body["filters"] = filters
    clauses = []
    for key, op, *rest in where:
        clause = {"key": key, "op": op}
        if rest:
            clause["values" if isinstance(rest[0], (list, tuple)) else "value"] = rest[0]
        clauses.append(clause)
    if clauses:
        body["where"] = clauses
    return body


def _sparse_body(sv: dict) -> dict:
    return {"indices": list(sv.keys()), "values": list(sv.values())}


def _vector_body(id, values, metadata=None, text="", sparse=None, named_vectors=None, **tenant) -> dict:
    body = {"id": id, "values": list(values), "metadata": metadata or {}, **tenant}
    if named_vectors:
        body["named_vectors"] = {k: list(v) for k, v in named_vectors.items()}
    if text:
        body["text"] = text
    if sparse:
        body["sparse"] = _sparse_body(sparse)
    return body
