#!/usr/bin/env python3
"""Assert-based self-check: builds the real nucladbd binary and drives it
through insert/batch_upsert/search/filter/delete via this package's own
Client — the same pattern test/chaos/kill_test.go uses on the Go side
(a real subprocess, not a mock server)."""

import contextlib
import io
import json
import os
import socket
import subprocess
import sys
import tempfile
import time
import urllib.error
from unittest.mock import patch

sys.path.insert(0, os.path.join(os.path.dirname(__file__), ".."))
from nucladb import (  # noqa: E402
    Client, DistanceMetric, InvalidArgument, NotFound, PermissionDenied, QuotaExceeded, RestClient,
    NucladbError, Unauthenticated,
)

REPO_ROOT = os.path.abspath(os.path.join(os.path.dirname(__file__), "..", "..", ".."))


def free_port() -> int:
    with contextlib.closing(socket.socket(socket.AF_INET, socket.SOCK_STREAM)) as s:
        s.bind(("127.0.0.1", 0))
        return s.getsockname()[1]


def wait_ready(client: Client, timeout: float = 5.0) -> None:
    deadline = time.time() + timeout
    last_err = None
    while time.time() < deadline:
        try:
            client.search([0.0] * 4, top_k=1)
            return
        except Exception as e:  # noqa: BLE001 - server not up yet, keep retrying
            last_err = e
            time.sleep(0.05)
    raise RuntimeError(f"server never became ready: {last_err}")


def check_api_keys(bin_path: str, tmp: str) -> None:
    """Issue, use and revoke a key on a server that requires keys."""
    root = "root-key-0123456789abcdef"
    grpc_port = free_port()
    proc = subprocess.Popen(
        [
            bin_path,
            "-data-dir", os.path.join(tmp, "keyed"),
            "-grpc-addr", f"127.0.0.1:{grpc_port}",
            "-http-addr", f"127.0.0.1:{free_port()}",
            "-dim", "4",
        ],
        env={**os.environ, "NUCLADB_API_KEY": root},
    )
    try:
        addr = f"127.0.0.1:{grpc_port}"
        with Client(addr, api_key=root) as admin:
            wait_ready(admin)
            admin.create_tenant("acme")
            key, info = admin.create_api_key(["acme"], name="ci", ttl_seconds=3600)
            assert key.startswith("nk_") and info.expires_unix - info.created_unix == 3600, info
            assert [k.id for k in admin.list_api_keys()] == [info.id]

            with Client(addr, tenant_id="acme", api_key=key) as user:
                user.insert("1", [1, 0, 0, 0])
                try:
                    user.list_api_keys()
                    raise AssertionError("a tenant key listed keys")
                except PermissionDenied:
                    pass

                admin.revoke_api_key(info.id)
                try:
                    user.insert("2", [1, 0, 0, 0])
                    raise AssertionError("a revoked key still worked")
                except Unauthenticated:
                    pass
    finally:
        proc.terminate()
        proc.wait(timeout=5)


def check_rest_batch_outcome() -> None:
    outcome = {"confirmed": "1", "not_started": "1", "unknown": "0", "confirmed_indices": "0"}
    body = {"code": "ABORTED", "error": "batch incomplete", "batch_outcome": outcome}
    url = "http://127.0.0.1:8080"
    failed = urllib.error.HTTPError(url, 409, "Conflict", {}, io.BytesIO(json.dumps(body).encode()))
    with patch("urllib.request.urlopen", side_effect=failed) as request:
        try:
            RestClient(url).batch_upsert([("1", [1.0], None)])
            raise AssertionError("expected a partial-batch error")
        except NucladbError as error:
            assert error.code == "ABORTED"
            assert error.batch_outcome == outcome
        assert request.call_count == 1


def main() -> None:
    check_rest_batch_outcome()
    with tempfile.TemporaryDirectory() as tmp:
        bin_path = os.path.join(tmp, "nucladbd")
        subprocess.run(
            ["go", "build", "-o", bin_path, "./cmd/nucladbd"],
            cwd=REPO_ROOT, check=True,
        )

        grpc_port = free_port()
        http_port = free_port()
        proc = subprocess.Popen([
            bin_path,
            "-data-dir", os.path.join(tmp, "data"),
            "-grpc-addr", f"127.0.0.1:{grpc_port}",
            "-http-addr", f"127.0.0.1:{http_port}",
            "-dim", "4",
            "-metric", "l2",
        ])
        try:
            with Client(f"127.0.0.1:{grpc_port}") as db:
                wait_ready(db)

                # numeric ids; string ids are checked further down (internal/api/grpc
                # parses them that way), not arbitrary text.
                assert db.insert("1", [1, 0, 0, 0]) == "1"
                assert db.insert("2", [0, 1, 0, 0], metadata={"color": "red"}) == "2"
                assert db.batch_upsert([
                    ("3", [0, 0, 1, 0], None),
                    ("4", [0, 0, 0, 1], {"color": "blue"}),
                ]) == 2

                top = db.search([1, 0, 0, 0], top_k=1, metric=DistanceMetric.L2)
                assert len(top) == 1 and top[0].id == "1", top
                close = db.search([1, 0, 0, 0], top_k=10, metric=DistanceMetric.L2, max_score=1)
                assert [r.id for r in close] == ["1"], close

                filtered = db.search([0, 0, 0, 0], top_k=10, filters={"color": "red"})
                assert [r.id for r in filtered] == ["2"], filtered

                where = db.search([0, 0, 0, 0], top_k=10, where=[("color", "in", ["red", "blue"])])
                assert sorted(r.id for r in where) == ["2", "4"], where
                assert [r.id for r in db.search([0, 0, 0, 0], top_k=10, where=[("color", "exists")])] != []

                vec, meta = db.get("2")
                assert vec == [0, 1, 0, 0] and meta == {"color": "red"}, (vec, meta)
                assert db.get("99") is None
                db.update_metadata("2", {"color": "green"})
                assert db.get("2")[1] == {"color": "green"}
                assert sorted(db.list(page_size=2)) == ["1", "2", "3", "4"]
                assert db.count() == 4

                db.create_tenant("small", dim=2, metric=DistanceMetric.COSINE, index="pq")
                db.set_quota("small", max_vectors=10)
                small = {t.id: t for t in db.list_tenants()}["small"]
                assert small.tenant_id == "small" and small.open_error == "", small
                assert (small.dim, small.metric, small.index, small.max_vectors) == (2, DistanceMetric.COSINE, "pq", 10), small
                db.delete_tenant("small")
                assert "small" not in {t.id for t in db.list_tenants()}

                # Deletes are idempotent: a second delete of the same id is
                # not an error, it just reports that nothing was deleted.
                assert db.delete("1") is True
                assert db.delete("1") is False

                after_delete = db.search([1, 0, 0, 0], top_k=10)
                assert "1" not in [r.id for r in after_delete], after_delete

                # Errors are typed, the same over gRPC and REST.
                db.create_tenant("full", dim=2, max_vectors=1)
                rest = RestClient(f"http://127.0.0.1:{http_port}", tenant_id="full")
                for client in (Client(f"127.0.0.1:{grpc_port}", tenant_id="full"), rest):
                    client.batch_upsert([("1", [1, 0], None)])
                    started = time.time()
                    try:
                        client.batch_upsert([("2", [0, 1], None)])
                        raise AssertionError("insert past the quota worked")
                    except QuotaExceeded as e:
                        assert e.code == "FAILED_PRECONDITION" and "quota" in e.message, e
                    # A full quota isn't retried like a rate limit.
                    assert time.time() - started < 2, "quota error was retried"
                    try:
                        client.batch_upsert([("1", [1, 0, 0], None)])  # an existing id: no quota needed
                        raise AssertionError("a 3-number vector went into a 2-dim tenant")
                    except InvalidArgument:
                        pass
                with Client(f"127.0.0.1:{grpc_port}", tenant_id="nope") as missing:
                    try:
                        missing.get("1")
                        raise AssertionError("get on a missing tenant returned")
                    except NotFound:
                        pass
                assert {t.id: t for t in rest.list_tenants()}["full"].metric == DistanceMetric.L2
                assert {t.id: t for t in rest.list_tenants()}["full"].open_error == ""

                # Typed metadata reads back with its types, over both
                # transports, whichever one wrote it.
                db.create_tenant("typed", dim=2)
                grpc_typed = Client(f"127.0.0.1:{grpc_port}", tenant_id="typed")
                rest_typed = RestClient(f"http://127.0.0.1:{http_port}", tenant_id="typed")
                grpc_typed.insert("1", [1, 0], {"year": 2024, "tags": ["go", "db"], "draft": False, "w": 0.25})
                # String ids, over both transports.
                uid = "3f2b8c1e-9a4d-4e7f-b1c2-5d6e7f8a9b0c"
                assert grpc_typed.insert(uid, [0.5, 0.5], {"src": "grpc"}) == uid
                rest_typed.batch_upsert([("notes/2026/a.md#3", [0.4, 0.6], {"src": "rest"})])
                for c in (grpc_typed, rest_typed):
                    assert c.get(uid)[1] == {"src": "grpc"}, c.get(uid)
                    assert c.get("notes/2026/a.md#3")[1] == {"src": "rest"}
                    assert {m.id for m in c.search([0.5, 0.5], top_k=4)} >= {uid, "notes/2026/a.md#3"}
                assert set(grpc_typed.list()) == {"1", uid, "notes/2026/a.md#3"}, list(grpc_typed.list())
                assert grpc_typed.delete(uid) is True and grpc_typed.get(uid) is None
                rest_typed.batch_upsert([("2", [0, 1], {"year": 2019, "tags": ["py"], "draft": True, "w": 1.5})])
                for c in (grpc_typed, rest_typed):
                    assert c.get("1")[1] == {"year": 2024, "tags": ["go", "db"], "draft": False, "w": 0.25}, c.get("1")
                    assert c.get("2")[1] == {"year": 2019, "tags": ["py"], "draft": True, "w": 1.5}, c.get("2")
                    assert [m.id for m in c.search([1, 0], filters={"tags": "db"})] == ["1"]
                    assert [m.id for m in c.search([1, 0], filters={"draft": True})] == ["2"]
                    assert [m.id for m in c.search([1, 0], filters={"year": 2024})] == ["1"]
                    assert c.search([1, 0], max_score=-1) == []
                    many = c.get_many(["1", "missing", "2"])
                    assert sorted(many) == ["1", "2"] and many["1"][1]["year"] == 2024, many
                    first, second = c.search_batch([{"query": [1, 0], "top_k": 1}, {"query": [1, 0], "top_k": 2, "with_vectors": True}])
                    assert len(first) == 1 and first[0].values == [] and len(second) == 2, (first, second)
                    assert len(second[0].values) == 2, second
                    assert sorted(c.list(where=[("year", "gte", 2024)])) == ["1"], list(c.list())
                    assert c.search([1, 0], filters={"tags": "db"})[0].metadata["year"] == 2024
                assert [m.id for m in grpc_typed.search([1, 0], where=[("w", "gt", 1.0)])] == ["2"]
                assert sorted(rest_typed.list(filters={"draft": True}, page_size=1)) == ["2"]
                rest_typed.batch_upsert([("4", [1, 1], {"year": 2019})])
                assert rest_typed.delete_where(where=[("year", "lt", 2020)]) == 2
                assert grpc_typed.delete_where(filters={"year": 2019}) == 0
                left = list(grpc_typed.list())
                assert "1" in left and "2" not in left and "4" not in left, left
                grpc_typed.insert("t1", [1, 0], {"kind": "db"}, text="Raft leader election", sparse={3: 1.0})
                rest_typed.batch_upsert([("t2", [0, 1], None, "pasta night", {4: 2.0})])
                for c in (grpc_typed, rest_typed):
                    assert [m.id for m in c.search(None, text_query="raft")] == ["t1"]
                    hits = c.search(None, sparse_query={4: 1.0, 3: 0.1})
                    assert [m.id for m in hits] == ["t2", "t1"] and hits[0].score == -2.0, hits
                    both = c.search([0, 1], text_query="raft", top_k=2)
                    assert {m.id for m in both} >= {"t1"}, both
                    assert c.get("t1")[1] == {"kind": "db"}, c.get("t1")
                grpc_typed.insert("n1", [1, 1], named_vectors={"title": [1, 0, 0]})
                rest_typed.batch_upsert([("n2", [1, -1], None, "", None, {"title": [0, 0, 1]})])
                for c in (grpc_typed, rest_typed):
                    hits = c.search([0, 0, 1], vector_name="title", with_vectors=True)
                    assert [m.id for m in hits] == ["n2", "n1"] and hits[0].values == [0, 0, 1], hits
                    rec = c.get_record("t1")
                    assert rec.text == "Raft leader election" and rec.sparse == {3: 1.0}, rec
                    assert c.get_record("n1").named_vectors == {"title": [1, 0, 0]}
                    assert c.get_record("missing") is None
                for c in (grpc_typed, rest_typed):
                    groups = c.search_groups(None, "kind", group_size=2, text_query="raft pasta")
                    assert [(k, [m.id for m in ms]) for k, ms in groups] == [("db", ["t1"])], groups
                try:
                    grpc_typed.delete_where()
                    raise AssertionError("delete_where with no filter was accepted")
                except InvalidArgument:
                    pass
                try:
                    grpc_typed.insert("3", [1, 1], {"bad": {"nested": 1}})
                    raise AssertionError("a nested object was accepted")
                except ValueError:
                    pass

        finally:
            proc.terminate()
            proc.wait(timeout=5)

        check_api_keys(bin_path, tmp)
        for unsafe in (lambda: Client("10.1.2.3:9090", api_key="k"), lambda: RestClient("http://10.1.2.3:8080", api_key="k")):
            try:
                unsafe()
                raise AssertionError("an API key was allowed over plaintext to a remote host")
            except ValueError:
                pass
        Client("10.1.2.3:9090", api_key="k", allow_insecure=True).close()
        print("OK: insert, batch_upsert, search, filters, get, update_metadata, "
              "list, count, tenant admin, typed metadata, delete and API keys all verified "
              "against a real nucladbd subprocess")


if __name__ == "__main__":
    main()
