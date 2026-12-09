import test from "node:test";
import assert from "node:assert/strict";
import { SimpleDbClient, createDrizzleProxy, createPrismaAdapter, looksLikeWrite, PrismaColumnType } from "../src/index.ts";

const URL = process.env.SIMPLEDB_URL;

test("SQL write classifier and Prisma adapter Bytes decoding & isolation level mapping", async () => {
  assert.equal(looksLikeWrite("/*!50000 INSERT INTO t VALUES (1) */"), true);
  assert.equal(looksLikeWrite("SELECT * FROM t FOR\nUPDATE"), true);
  assert.equal(looksLikeWrite("SELECT * FROM t LOCK\nIN  SHARE\tMODE"), true);
  assert.equal(looksLikeWrite("SELECT --1"), false);
  assert.equal(looksLikeWrite("/*+ MAX_EXECUTION_TIME(100) */ SELECT 1"), false);
  assert.equal(looksLikeWrite("/*!50000*/ INSERT INTO t VALUES (1)"), true);
  assert.equal(looksLikeWrite("/*!50000 */ SELECT 1"), false);
  assert.equal(looksLikeWrite("@@@ unknown"), true);
  assert.equal(looksLikeWrite("   /* only comment */ "), false);

  let capturedIsolation: string | undefined;
  const fakeClient = {
    async query() {
      return {
        columns: [
          { name: "id", data_type: "INT" },
          { name: "raw", data_type: "BLOB" },
        ],
        rows: [
          [1, "deadbeef"],
          [2, null],
        ],
        rows_affected: 0,
        last_insert_id: null,
        lsn: 1,
        node_role: "primary" as const,
        execution_ms: 0.1,
      };
    },
    async beginTx(opts?: { isolation?: string }) {
      capturedIsolation = opts?.isolation;
      return {
        async query() {
          return { columns: [], rows: [], rows_affected: 0, last_insert_id: null, lsn: 1, node_role: "primary" as const, execution_ms: 0.1 };
        },
        async commit() { return 2; },
        async rollback() {},
      };
    },
  } as unknown as SimpleDbClient;

  const prisma = createPrismaAdapter(fakeClient);
  const res = await prisma.queryRaw({ sql: "SELECT id, raw FROM blobs", args: [] });
  assert.equal(res.ok, true);
  if (res.ok) {
    assert.equal(res.value.columnTypes[1], PrismaColumnType.Bytes);
    assert.ok(res.value.rows[0][1] instanceof Uint8Array);
    assert.deepEqual(Array.from(res.value.rows[0][1] as Uint8Array), [0xde, 0xad, 0xbe, 0xef]);
    assert.equal(res.value.rows[1][1], null);
  }

  const tx1 = await prisma.startTransaction("SERIALIZABLE");
  assert.equal(tx1.ok, true);
  assert.equal(capturedIsolation, "strict_snapshot");

  const tx2 = await prisma.startTransaction("READ COMMITTED");
  assert.equal(tx2.ok, true);
  assert.equal(capturedIsolation, "read_committed");

  // Round-2: Prisma commit() failure triggers rollback(); TS SDK preserves unsafe BigInt & typed envelopes
  let rbCount = 0;
  let capturedReqBody = "";
  const mockClient = new SimpleDbClient({
    url: "http://127.0.0.1:1",
    retry: { maxRetries: 0 },
    fetch: (async (input: RequestInfo | URL, init?: RequestInit) => {
      const urlStr = String(input);
      capturedReqBody = String(init?.body ?? "");
      if (urlStr.endsWith("/v1/query")) {
        return new Response(
          '{"columns":[{"name":"id","type":"BIGINT"},{"name":"note","type":"VARCHAR"}],"rows":[[9007199254740993,"9007199254740993"]],"rows_affected":0,"last_insert_id":null,"lsn":10,"node_role":"primary","execution_ms":0.1}',
          { status: 200, headers: { "content-type": "application/json" } },
        );
      }
      if (urlStr.endsWith("/v1/tx/begin")) {
        return new Response('{"tx_id":"tx-p","read_lsn":10,"expires_in_secs":30}', { status: 200 });
      }
      if (urlStr.endsWith("/v1/tx/commit")) {
        return new Response('{"error":{"code":1213,"sql_state":"40001","message":"conflict","retryable":true}}', { status: 409 });
      }
      if (urlStr.endsWith("/v1/tx/rollback")) {
        rbCount++;
        return new Response('{"rolled_back":true}', { status: 200 });
      }
      return new Response("{}", { status: 404 });
    }) as typeof globalThis.fetch,
  });

  const bigRes = await mockClient.query("SELECT id, note FROM t WHERE id = ? AND ts = ?", [
    9007199254740993n,
    new Date("2026-05-01T10:20:30.000Z"),
  ]);
  assert.equal(bigRes.rows[0][0], 9007199254740993n);
  assert.equal(bigRes.rows[0][1], "9007199254740993");
  assert.ok(capturedReqBody.includes('"$smdb_i64":"9007199254740993"'));
  assert.ok(capturedReqBody.includes('"$smdb_timestamp":"2026-05-01T10:20:30.000Z"'));

  const prismaFail = createPrismaAdapter(mockClient);
  // Round-4: Prisma queryRaw normalizes unsafe BigInt cells to string (JSON.stringify-safe)
  const prismaBigRes = await prismaFail.queryRaw({ sql: "SELECT id, note FROM t", args: [] });
  assert.equal(prismaBigRes.ok, true);
  if (prismaBigRes.ok) {
    assert.equal(prismaBigRes.value.rows[0][0], "9007199254740993");
    assert.equal(typeof prismaBigRes.value.rows[0][0], "string");
    assert.doesNotThrow(() => JSON.stringify(prismaBigRes.value));
  }
  // Round-4: Non-finite NaN / Infinity SQL params rejected client-side
  await assert.rejects(() => mockClient.query("SELECT ?", [Number.NaN]), TypeError);
  await assert.rejects(() => mockClient.query("SELECT ?", [Number.POSITIVE_INFINITY]), TypeError);
  await assert.rejects(() => mockClient.query("SELECT ?", [{ nested: Number.NaN }]), TypeError);

  const txFail = await prismaFail.startTransaction();
  assert.equal(txFail.ok, true);
  if (txFail.ok) {
    const cm = await txFail.value.commit();
    assert.equal(cm.ok, false);
    assert.equal(rbCount, 1);
  }

  // Round-3: Nested JSON objects/arrays must NOT get $smdb_* envelopes, and txBatch must send x-db-min-lsn
  let capturedTxBatchMinLsn: string | undefined;
  let capturedNestedBody = "";
  const r3Client = new SimpleDbClient({
    url: "http://127.0.0.1:1",
    retry: { maxRetries: 0 },
    fetch: (async (input: RequestInfo | URL, init?: RequestInit) => {
      const urlStr = String(input);
      const hdrs = (init?.headers ?? {}) as Record<string, string>;
      if (urlStr.endsWith("/v1/query")) {
        capturedNestedBody = String(init?.body ?? "");
        return new Response('{"columns":[],"rows":[],"rows_affected":1,"last_insert_id":null,"lsn":55,"node_role":"primary","execution_ms":0.1}', { status: 200 });
      }
      if (urlStr.endsWith("/v1/tx/batch")) {
        capturedTxBatchMinLsn = hdrs["x-db-min-lsn"];
        return new Response('{"results":[],"commit_lsn":56,"duration_ms":0.1}', { status: 200 });
      }
      return new Response("{}", { status: 404 });
    }) as typeof globalThis.fetch,
  });
  await r3Client.query("INSERT INTO docs VALUES (?, ?)", [
    new Date("2026-05-01T10:20:30.000Z"),
    { createdAt: new Date("2026-05-01T10:20:30.000Z"), raw: new Uint8Array([0xca, 0xfe]), big: 9007199254740993n },
  ]);
  const parsedNested = JSON.parse(capturedNestedBody);
  assert.deepEqual(parsedNested.params[0], { $smdb_timestamp: "2026-05-01T10:20:30.000Z" });
  assert.equal(parsedNested.params[1].createdAt, "2026-05-01T10:20:30.000Z");
  assert.equal(parsedNested.params[1].raw, "cafe");
  assert.equal(parsedNested.params[1].big, "9007199254740993");
  assert.equal(JSON.stringify(parsedNested.params[1]).includes("$smdb_"), false);

  await r3Client.txBatch([{ sql: "INSERT INTO docs VALUES (?)", params: [1] }]);
  assert.equal(capturedTxBatchMinLsn, "55");
});

test("Drizzle ORM HTTP Proxy & Prisma Driver Adapter live E2E", { skip: !URL }, async () => {
  const client = new SimpleDbClient({ url: URL!, tenant: "default" });

  // --- 1. Drizzle ORM mysql-proxy adapter ---
  const drizzle = createDrizzleProxy(client);
  await drizzle.query("DROP TABLE IF EXISTS orm_items", [], "execute");
  await drizzle.query("CREATE TABLE orm_items (id INT PRIMARY KEY, title VARCHAR(64), price INT)", [], "execute");

  const batchWrites = await drizzle.batch([
    { sql: "INSERT INTO orm_items VALUES (?, ?, ?)", params: [1, "book", 20], method: "execute" },
    { sql: "INSERT INTO orm_items VALUES (?, ?, ?)", params: [2, "pen", 5], method: "execute" },
  ]);
  assert.equal(batchWrites.length, 2);

  const batchReads = await drizzle.batch([
    { sql: "SELECT id, title FROM orm_items ORDER BY id", params: [], method: "all" },
    { sql: "SELECT SUM(price) FROM orm_items", params: [], method: "all" },
  ]);
  assert.equal(batchReads[0].rows.length, 2);
  assert.equal(batchReads[0].rows[0][1], "book");

  // --- 2. Prisma DriverAdapter (queryRaw, executeRaw, startTransaction commit & rollback) ---
  const prisma = createPrismaAdapter(client);
  assert.equal(prisma.provider, "mysql");

  const execRes = await prisma.executeRaw({
    sql: "INSERT INTO orm_items VALUES (?, ?, ?)",
    args: [3, "lamp", 50],
  });
  assert.equal(execRes.ok, true);
  if (execRes.ok) assert.equal(execRes.value, 1);

  const txStart = await prisma.startTransaction();
  assert.equal(txStart.ok, true);
  if (txStart.ok) {
    const tx = txStart.value;
    const txIns = await tx.executeRaw({ sql: "INSERT INTO orm_items VALUES (?, ?, ?)", args: [4, "rolled_back", 99] });
    assert.equal(txIns.ok, true);
    const rb = await tx.rollback();
    assert.equal(rb.ok, true);
  }

  const txStart2 = await prisma.startTransaction();
  assert.equal(txStart2.ok, true);
  if (txStart2.ok) {
    const tx = txStart2.value;
    await tx.executeRaw({ sql: "UPDATE orm_items SET price = ? WHERE id = ?", args: [25, 1] });
    const cm = await tx.commit();
    assert.equal(cm.ok, true);
  }

  const qRes = await prisma.queryRaw({
    sql: "SELECT id, title, price FROM orm_items ORDER BY id",
    args: [],
  });
  assert.equal(qRes.ok, true);
  if (qRes.ok) {
    assert.deepEqual(qRes.value.columnNames, ["id", "title", "price"]);
    assert.equal(qRes.value.columnTypes[0], PrismaColumnType.Int32);
    assert.equal(qRes.value.rows.length, 3);
    assert.equal(qRes.value.rows[0][2], 25);
  }
});
