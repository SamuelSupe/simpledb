import test from "node:test";
import assert from "node:assert/strict";
import { SimpleDbClient, createDrizzleProxy, createPrismaAdapter, PrismaColumnType } from "../src/index.ts";

const URL = process.env.SIMPLEDB_URL;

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
