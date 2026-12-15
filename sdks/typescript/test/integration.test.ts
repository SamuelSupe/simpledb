import assert from "node:assert/strict";
import { describe, it } from "node:test";
import { SimpleDbClient, SimpleDbError } from "../src/index.ts";

const URL = process.env.SIMPLEDB_URL;
const ADMIN_TOKEN = process.env.SIMPLEDB_ADMIN_TOKEN ?? "adm-secret";

const distributedUrl = process.env.SIMPLEDB_DISTRIBUTED_URL;
it("preserves the full global timestamp separately from the local LSN", { skip: !distributedUrl }, async () => {
  const client = new SimpleDbClient({ url: distributedUrl! });
  await client.query("DROP TABLE IF EXISTS ts_watermarks");
  await client.query("CREATE TABLE ts_watermarks (id BIGINT PRIMARY KEY) PARTITION BY HASH(id) PARTITIONS 3");
  await client.query("INSERT INTO ts_watermarks VALUES (17)");
  const ts = client.lastGlobalTs;
  assert.ok(ts > BigInt(Number.MAX_SAFE_INTEGER));
  await client.query("SELECT 7");
  const result = await client.query("SELECT id FROM ts_watermarks");
  assert.deepEqual(result.rows, [[17]]);
  assert.equal(client.lastGlobalTs, BigInt(result.lsn));
  await client.query("SELECT 8");
  assert.ok(BigInt(client.lastLsn) < ts);
  await client.query("DROP TABLE ts_watermarks");
});

describe("SimpleDB TypeScript SDK live integration", { skip: !URL }, () => {
  it("supports DDL, causal RYW across replicas, queryBatch, txBatch, queryStream, withTransaction, and idempotency", async () => {
    const db = new SimpleDbClient({ url: URL!, adminToken: ADMIN_TOKEN });

    const health = await db.health();
    assert.equal(health.status, "ok");

    await db.query("DROP TABLE IF EXISTS ts_orders");
    await db.query("CREATE TABLE ts_orders (id BIGINT PRIMARY KEY, item VARCHAR(64), qty BIGINT, meta JSON)");

    // 1. Causal RYW: insert on Primary -> immediate read routed to Replica with auto X-DB-Min-LSN!
    let replicaReads = 0;
    for (let i = 1; i <= 8; i++) {
      const w = await db.query(
        "INSERT INTO ts_orders (id, item, qty, meta) VALUES (?, ?, ?, ?)",
        [i, `sku_${i}`, i * 10, JSON.stringify({ tier: i % 2 === 0 ? "vip" : "std" })],
      );
      assert.equal(w.node_role, "primary");
      assert.ok(db.lastLsn >= w.lsn);

      const r = await db.query("SELECT item, qty, meta->>'$.tier' FROM ts_orders WHERE id = ?", [i]);
      assert.deepEqual(r.rows[0], [`sku_${i}`, i * 10, i % 2 === 0 ? "vip" : "std"]);
      if (r.node_role === "replica") replicaReads++;
    }
    assert.ok(replicaReads >= 4, `expected majority replica RYW reads, got ${replicaReads}/8`);

    const script = await db.query("SELECT ? AS msg; SELECT COUNT(*) FROM ts_orders", ["a;b"]);
    assert.deepEqual(script.results?.map(r => r.rows), [[["a;b"]], [[8]]]);

    await assert.rejects(
      db.query("SELECT 1; INSERT INTO ts_orders (id) VALUES (1); DELETE FROM ts_orders"),
      (err: unknown) => err instanceof SimpleDbError && err.code === 1062 && err.statementIndex === 2,
    );

    // 2. Pipelined read-only queryBatch -> Replica
    const batch = await db.queryBatch([
      { sql: "SELECT qty FROM ts_orders WHERE id = ?", params: [1] },
      { sql: "SELECT qty FROM ts_orders WHERE id = ?", params: [8] },
    ]);
    assert.equal(batch.node_role, "replica");
    assert.equal(batch.results[0].rows[0][0], 10);
    assert.equal(batch.results[1].rows[0][0], 80);

    // 3. Atomic 1-RTT txBatch
    const txb = await db.txBatch([
      { sql: "UPDATE ts_orders SET qty = qty - 5 WHERE id = ?", params: [1] },
      { sql: "UPDATE ts_orders SET qty = qty + 5 WHERE id = ?", params: [2] },
    ]);
    assert.ok(txb.commit_lsn > 0);
    const check = await db.query("SELECT qty FROM ts_orders WHERE id IN (1, 2) ORDER BY id ASC");
    assert.deepEqual(check.rows, [[5], [25]]);

    // 4. NDJSON Streaming
    const { header, rows } = await db.queryStream("SELECT id, qty FROM ts_orders ORDER BY id ASC");
    assert.equal(header.columns.length, 2);
    const streamed: unknown[][] = [];
    for await (const row of rows) streamed.push(row);
    assert.equal(streamed.length, 8);

    // 5. withTransaction (commit + rollback on thrown error)
    const committed = await db.withTransaction(async (tx) => {
      await tx.query("UPDATE ts_orders SET qty = 777 WHERE id = 3");
      const r = await tx.query("SELECT qty FROM ts_orders WHERE id = 3");
      return r.rows[0][0];
    }, { isolation: "strict_snapshot" });
    assert.equal(committed, 777);

    await assert.rejects(
      db.withTransaction(async (tx) => {
        await tx.query("UPDATE ts_orders SET qty = 9999 WHERE id = 4");
        throw new Error("force rollback");
      }),
      /force rollback/,
    );
    const afterRb = await db.query("SELECT qty FROM ts_orders WHERE id = 4");
    assert.equal(afterRb.rows[0][0], 40);

    // 6. Explicit idempotency key deduplication
    await db.query("UPDATE ts_orders SET qty = qty + 100 WHERE id = 5", [], { idempotencyKey: "ts-idem-1" });
    await db.query("UPDATE ts_orders SET qty = qty + 100 WHERE id = 5", [], { idempotencyKey: "ts-idem-1" });
    const afterIdem = await db.query("SELECT qty FROM ts_orders WHERE id = 5");
    assert.equal(afterIdem.rows[0][0], 150);

    // 7. Typed SimpleDbError on invalid SQL
    await assert.rejects(
      db.query("SELECT * FROM nonexistent_table_xyz"),
      (err: unknown) => err instanceof SimpleDbError && err.httpStatus >= 400 && err.code > 0,
    );

    // 8. Admin diagnostics
    const audit = await db.adminDiagnostics("audit");
    assert.ok(Array.isArray(audit.events));
  });
});

describe("SimpleDB TypeScript SDK commit retry safety", () => {
  it("never re-runs withTransaction closure on ambiguous 503 commit error", async () => {
    let commitCalls = 0;
    const mockFetch: typeof globalThis.fetch = async (input) => {
      const url = String(input);
      if (url.endsWith("/v1/tx/begin")) {
        return new Response(JSON.stringify({ tx_id: "tx-ts", read_lsn: 1, expires_in_secs: 30, node_role: "primary" }), { status: 200 });
      }
      if (url.endsWith("/v1/query")) {
        return new Response(JSON.stringify({ columns: [], rows: [], rows_affected: 1, lsn: 2, node_role: "primary", execution_ms: 0.1 }), { status: 200 });
      }
      if (url.endsWith("/v1/tx/commit")) {
        commitCalls++;
        return new Response(JSON.stringify({ error: { code: 1205, sql_state: "HY000", message: "ambiguous", retryable: true } }), { status: 503 });
      }
      return new Response(JSON.stringify({ rolled_back: true }), { status: 200 });
    };

    const db = new SimpleDbClient({
      url: "http://127.0.0.1:1",
      retry: { maxRetries: 2, baseBackoffMs: 5, maxBackoffMs: 20 },
      fetch: mockFetch,
    });
    let fnCalls = 0;
    await assert.rejects(
      db.withTransaction(async (tx) => {
        fnCalls++;
        await tx.query("INSERT INTO x VALUES (?)", [new Uint8Array([1, 2, 3])]);
      }),
      (err: unknown) => err instanceof SimpleDbError && err.httpStatus === 503,
    );
    assert.equal(fnCalls, 1, "withTransaction must NOT re-run closure on ambiguous 503 commit");
    assert.equal(commitCalls, 3, "commit must retry with same Idempotency-Key");
  });
});
