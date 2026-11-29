// Runs the client against a real nucladbd: NUCLADB_BIN, or nucladbd on PATH.
import { test, before, after } from "node:test";
import assert from "node:assert/strict";
import { spawn } from "node:child_process";
import { mkdtempSync, rmSync } from "node:fs";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { Client, NucladbError } from "../dist/index.js";

const port = 18300 + Math.floor(Math.random() * 500);
const url = `http://127.0.0.1:${port}`;
let server, dir;

before(async () => {
  dir = mkdtempSync(join(tmpdir(), "nucladb-ts-"));
  server = spawn(process.env.NUCLADB_BIN || "nucladbd", [
    "-data-dir", join(dir, "data"),
    "-http-addr", `127.0.0.1:${port}`,
    "-grpc-addr", `127.0.0.1:${port + 1000}`,
  ], { stdio: "ignore" });
  for (let i = 0; i < 100; i++) {
    try {
      if ((await fetch(url + "/healthz")).ok) return;
    } catch {}
    await new Promise((r) => setTimeout(r, 100));
  }
  throw new Error("nucladbd didn't start");
});

after(() => {
  server?.kill();
  rmSync(dir, { recursive: true, force: true });
});

test("vectors, search and filters", async () => {
  const db = new Client(url, { tenantId: "ts" });
  await db.createTenant("ts", { dim: 2, metric: "cosine" });
  assert.equal(await db.insert({ id: "a", values: [1, 0], metadata: { year: 2024, tags: ["db", "go"] } }), "a");
  assert.equal(await db.upsert([
    { id: "b", values: [0, 1], metadata: { year: 2020 }, text: "raft leader election", sparse: { indices: [3], values: [2] } },
    { id: "c", values: [0.7, 0.7], namedVectors: { title: [1, 0, 0] } },
  ]), 2);
  assert.equal(await db.count(), 3);

  const hits = await db.search([1, 0], { topK: 2, withVectors: true });
  assert.deepEqual(hits.map((m) => m.id), ["a", "c"]);
  assert.equal(hits[0].score, 0);
  assert.deepEqual(hits[0].values, [1, 0]);
  assert.deepEqual(hits[0].metadata, { year: 2024, tags: ["db", "go"] });

  const recent = await db.search([0, 1], { where: [{ key: "year", op: "gte", value: 2023 }] });
  assert.deepEqual(recent.map((m) => m.id), ["a"]);
  assert.deepEqual((await db.search([0, 1], { filters: { tags: "go" } })).map((m) => m.id), ["a"]);

  assert.deepEqual((await db.search(null, { textQuery: "election" })).map((m) => m.id), ["b"]);
  assert.deepEqual((await db.search(null, { sparseQuery: { indices: [3], values: [1] } })).map((m) => m.id), ["b"]);
  assert.deepEqual((await db.search([0, 0, 1], { vectorName: "title" })).map((m) => m.id), ["c"]);
  const hybrid = await db.search([1, 0], { textQuery: "raft", topK: 3 });
  assert.equal(hybrid.length, 3);

  const groups = await db.searchGroups([1, 0], "year", { groupSize: 2 });
  assert.deepEqual(groups.map((g) => g.key), ["2024", "2020"]);
  const batch = await db.searchBatch([{ query: [1, 0], topK: 1 }, { query: [0, 1], topK: 1 }]);
  assert.deepEqual(batch.map((r) => r[0].id), ["a", "b"]);
});

test("get, update, list and delete", async () => {
  const db = new Client(url, { tenantId: "ts" });
  const b = await db.get("b");
  assert.equal(b.text, "raft leader election");
  assert.deepEqual(b.sparse, { indices: [3], values: [2] });
  assert.deepEqual((await db.get("c")).namedVectors, { title: [1, 0, 0] });
  assert.equal(await db.get("missing"), null);

  const many = await db.getMany(["a", "missing"]);
  assert.deepEqual([...many.keys()], ["a"]);

  await db.updateMetadata("b", { year: 2025 });
  assert.deepEqual((await db.get("b")).metadata, { year: 2025 });
  assert.equal((await db.get("b")).text, "raft leader election");

  const all = [];
  for await (const id of db.list({ pageSize: 1 })) all.push(id);
  assert.deepEqual(all.sort(), ["a", "b", "c"]);
  const recent = [];
  for await (const id of db.list({ where: [{ key: "year", op: "gt", value: 2024 }] })) recent.push(id);
  assert.deepEqual(recent, ["b"]);

  assert.equal(await db.deleteWhere({ filters: { year: 2025 } }), 1);
  assert.equal(await db.delete("a"), true);
  assert.equal(await db.delete("a"), false);
  assert.equal(await db.count(), 1);
});

test("tenants and errors", async () => {
  const db = new Client(url);
  const ts = (await db.listTenants()).find((t) => t.tenantId === "ts");
  assert.equal(ts.dim, 2);
  assert.equal(ts.metric, "cosine");
  await db.setQuota("ts", { maxVectors: 5 });
  assert.equal((await db.listTenants()).find((t) => t.tenantId === "ts").maxVectors, 5);

  await assert.rejects(new Client(url, { tenantId: "ts" }).search([1, 2, 3]), (e) =>
    e instanceof NucladbError && e.code === "INVALID_ARGUMENT" && e.status === 400);
  await assert.rejects(db.createKey(), (e) => e.code === "FAILED_PRECONDITION");
  await assert.rejects(new Client("http://127.0.0.1:1").count(), (e) => e.code === "UNAVAILABLE");
  assert.throws(() => new Client("http://example.com", { apiKey: "k" }), /without TLS/);
  new Client("https://example.com", { apiKey: "k" });

  await db.deleteTenant("ts");
  assert.equal((await db.listTenants()).some((t) => t.tenantId === "ts"), false);
});
