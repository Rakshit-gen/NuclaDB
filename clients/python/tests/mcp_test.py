#!/usr/bin/env python3
"""Assert-based self-check for nucladb-mcp: drives the MCP tools against a
real nucladbd subprocess, like smoke_test.py does for the client. The
embedder is a stand-in that counts four words, so the test needs neither
torch nor a model download and the expected ranking is obvious."""

import asyncio
import os
import subprocess
import sys
import tempfile
import time

sys.path.insert(0, os.path.join(os.path.dirname(__file__), ".."))
from mcp.server.mcpserver.exceptions import ToolError, UnexpectedToolError  # noqa: E402

from nucladb import Client, DistanceMetric, RestClient, RestError  # noqa: E402
from nucladb.mcp_server import build, check_tenant  # noqa: E402
from smoke_test import REPO_ROOT, free_port, wait_ready  # noqa: E402

WORDS = ["cat", "dog", "car", "boat"]


def embed(texts: list[str]) -> list[list[float]]:
    # the 0.01 keeps a text with none of the words off the zero vector,
    # which has no cosine direction
    return [[t.lower().count(w) + 0.01 for w in WORDS] for t in texts]


def call(server, tool: str, **args):
    return asyncio.run(server.call_tool(tool, args)).structured_content["result"]


def fails(server, tool: str, **args) -> str:
    """The message the agent reads when tool refuses args. A crash would
    only show it "Error executing tool", so that counts as a failure here."""
    try:
        call(server, tool, **args)
    except UnexpectedToolError as e:
        raise AssertionError(f"{tool} crashed instead of refusing: {e.__cause__!r}")
    except ToolError as e:
        return str(e)
    raise AssertionError(f"{tool}({args}) should have failed")


def main() -> None:
    with tempfile.TemporaryDirectory() as tmp:
        bin_path = os.path.join(tmp, "nucladbd")
        subprocess.run(
            ["go", "build", "-o", bin_path, "./cmd/nucladbd"],
            cwd=REPO_ROOT, check=True,
        )

        grpc_port = free_port()
        proc = subprocess.Popen([
            bin_path,
            "-data-dir", os.path.join(tmp, "data"),
            "-grpc-addr", f"127.0.0.1:{grpc_port}",
            "-http-addr", f"127.0.0.1:{free_port()}",
            "-dim", "4",
        ])
        try:
            addr = f"127.0.0.1:{grpc_port}"
            with Client(addr) as default:
                wait_ready(default)
            with Client(addr, tenant_id="memory") as db:
                # "memory" doesn't exist yet, so this also covers creating it
                check_tenant(db, len(WORDS))
                made = {t.id: t for t in db.list_tenants()}["memory"]
                assert (made.dim, made.metric) == (4, DistanceMetric.COSINE), made
                server = build(db, embed)

                ids = call(server, "add_texts", texts=[
                    "the cat sat on the mat",
                    "a dog chased the ball",
                    "my car needs new tyres",
                ])
                assert len(ids) == 3 and len(set(ids)) == 3, ids

                top = call(server, "search", query="where is the cat", top_k=1)
                assert [m["text"] for m in top] == ["the cat sat on the mat"], top

                assert call(server, "count") == 3
                # same text, same id: adding it again updates instead of duplicating
                again = call(server, "add_texts", texts=["the cat sat on the mat"])
                assert again == ids[:1], (again, ids)
                assert call(server, "count") == 3

                twice = call(server, "add_texts", texts=["a boat", "a boat"])
                assert twice[0] == twice[1], twice
                assert call(server, "count") == 4

                call(server, "add_texts", texts=["a dog in a car"], metadata={"source": "notes"})
                only_notes = call(server, "search", query="dog", filters={"source": "notes"})
                assert [m["text"] for m in only_notes] == ["a dog in a car"], only_notes
                assert only_notes[0]["metadata"] == {"source": "notes"}, only_notes
                # adding it again without metadata keeps the metadata it had
                call(server, "add_texts", texts=["a dog in a car"])
                kept = call(server, "search", query="dog", filters={"source": "notes"})
                assert kept and kept[0]["metadata"] == {"source": "notes"}, kept
                # an explicit {} clears it
                call(server, "add_texts", texts=["a dog in a car"], metadata={})
                assert call(server, "search", query="dog", filters={"source": "notes"}) == []

                got = call(server, "get", id=ids[1])
                assert got == {"id": ids[1], "text": "a dog chased the ball", "metadata": {}}, got
                assert call(server, "get", id="12345") is None

                assert call(server, "delete", id=ids[1]) is True
                assert call(server, "get", id=ids[1]) is None
                assert ids[1] not in [m["id"] for m in call(server, "search", query="dog", top_k=10)]
                assert call(server, "delete", id=ids[1]) is False  # already gone: not an error

                assert "empty" in fails(server, "add_texts", texts=[])
                assert "non-whitespace" in fails(server, "add_texts", texts=["ok", "  "])
                assert "at most 256" in fails(server, "add_texts", texts=["cat"] * 257)
                assert "reserved" in fails(server, "add_texts", texts=["cat"], metadata={"text": "x"})
                assert "split longer" in fails(server, "add_texts", texts=["cat" * 5000])

                assert "empty" in fails(server, "search", query=" ")
                assert "between 1 and 50" in fails(server, "search", query="cat", top_k=0)
                assert "between 1 and 50" in fails(server, "search", query="cat", top_k=51)

                # a model that makes 3-dim vectors against the 4-dim tenant
                short = build(db, lambda texts: [v[:3] for v in embed(texts)])
                msg = fails(short, "add_texts", texts=["cat"])
                assert "INVALID_ARGUMENT" in msg and "embedding model" in msg, msg
                assert "INVALID_ARGUMENT" in fails(short, "search", query="cat")

                try:
                    check_tenant(db, 384)
                except SystemExit as e:
                    assert "4-dim" in str(e) and "384-dim" in str(e), e
                else:
                    raise AssertionError("check_tenant accepted a 384-dim model for a 4-dim tenant")

                tools = {t.name: t.annotations for t in asyncio.run(server.list_tools())}
                assert sorted(tools) == ["add_texts", "count", "delete", "get", "search"], tools
                assert all(tools[n].read_only_hint for n in ("search", "get", "count")), tools
                assert tools["delete"].destructive_hint and not tools["add_texts"].destructive_hint, tools

            print("OK: add_texts, search, filters, get, delete, count, refusals, "
                  "error passthrough, tenant setup and tool hints all verified "
                  "against a real nucladbd subprocess")
        finally:
            proc.terminate()
            proc.wait(timeout=5)

        check_rest(bin_path, tmp)


def check_rest(bin_path: str, tmp: str) -> None:
    """The console's setup: a server that requires keys, reached over REST,
    a tenant limited to 10 requests/s, and a key scoped to that tenant."""
    root = "root-key-0123456789abcdef"
    http_port = free_port()
    proc = subprocess.Popen(
        [
            bin_path,
            "-data-dir", os.path.join(tmp, "rest-data"),
            "-grpc-addr", f"127.0.0.1:{free_port()}",
            "-http-addr", f"127.0.0.1:{http_port}",
            "-dim", "4",
        ],
        env={**os.environ, "NUCLADB_API_KEY": root},
    )
    url = f"http://127.0.0.1:{http_port}"
    try:
        admin = RestClient(url, api_key=root)
        deadline = time.time() + 5
        while True:
            try:
                admin.list_tenants()
                break
            except RestError:
                if time.time() > deadline:
                    raise
                time.sleep(0.05)
        admin.create_tenant("hosted", max_qps=10, dim=4, metric=DistanceMetric.COSINE)
        key = admin._call("POST", "/v1/keys", {"name": "mcp", "tenants": ["hosted"]})["key"]

        db = RestClient(url, tenant_id="hosted", api_key=key)
        check_tenant(db, len(WORDS))  # scoped key: falls back to a probe search
        try:
            check_tenant(db, 384)
        except SystemExit as e:
            assert "dim 384" in str(e), e
        else:
            raise AssertionError("check_tenant accepted a 384-dim model for a 4-dim tenant over REST")

        server = build(db, embed)
        # 25 texts against a 10/s tenant: sent 10 at a time, waiting out 429s
        texts = [f"note {i} about a cat" for i in range(24)] + ["my car needs new tyres"]
        ids = call(server, "add_texts", texts=texts)
        assert len(set(ids)) == 25, ids
        time.sleep(1.1)
        assert call(server, "count") == 25
        top = call(server, "search", query="car", top_k=1)
        assert [m["text"] for m in top] == ["my car needs new tyres"], top
        assert call(server, "get", id=ids[0])["text"] == texts[0]
        assert call(server, "delete", id=ids[0]) is True
        assert call(server, "get", id=ids[0]) is None

        short = build(db, lambda texts: [v[:3] for v in embed(texts)])
        msg = fails(short, "add_texts", texts=["cat"])
        assert "INVALID_ARGUMENT" in msg and "embedding model" in msg, msg

        other = RestClient(url, tenant_id="default", api_key=key)
        assert "PERMISSION_DENIED" in fails(build(other, embed), "count")
        print("OK: REST transport with a scoped key, 10/s tenant batching and 429 retries, "
              "size probe and error passthrough verified against a real nucladbd subprocess")
    finally:
        proc.terminate()
        proc.wait(timeout=5)


if __name__ == "__main__":
    main()
