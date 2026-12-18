import assert from "node:assert/strict";
import test from "node:test";
import { GenerationMismatch, SimpleDbClient } from "../src/index.ts";

const url = process.env.SIMPLEDB_TEST_NATIVE_URL;
test("retire pending commits, streams and concurrent responses across generation change", { skip: !url }, async () => {
  const old = await SimpleDbClient.native({ url: url! });
  const first = old.clusterIdentity!;
  const high = 471234935382867969n;
  await old.query("SELECT 1");
  await old.query("SELECT check_floor");
  const {rows} = await old.queryStream("SELECT 1");
  assert.deepEqual((await rows.next()).value, [1]);
  const tx = await old.beginTx();
  const delayed = assert.rejects(old.query("SELECT delayed"), GenerationMismatch);
  await old.query("SELECT barrier");
  let key = "";
  await assert.rejects(tx.commit(), (err: unknown) => {
    assert.ok(err instanceof GenerationMismatch);
    key = err.idempotencyKey!;
    assert.ok(key);
    assert.deepEqual(err.source, first);
    return true;
  });
  await tx.rollback();
  await assert.rejects(rows.next(), GenerationMismatch);
  for (const client of [old, old.newSession(), old.forTenant("new")]) {
    await assert.rejects(client.query("SELECT forbidden"), GenerationMismatch);
  }
  const fresh = await SimpleDbClient.native({url: url!});
  await delayed;
  const receipt = await fresh.lookupReceipt(first, "tx_commit", key, "a".repeat(64));
  assert.equal(receipt.source_lsn, high);
  assert.equal(fresh.lastLsn, 0);
  await fresh.query("SELECT fresh");
  assert.equal(fresh.lastLsn, 7);
  assert.equal(old.lastLsn, high);
});

test("reconnect to a real restored cluster", { skip: !process.env.SIMPLEDB_DR_URL, timeout: 150000 }, async () => {
  const env = (key: string) => process.env["SIMPLEDB_DR_" + key]!;
  const { writeFileSync, existsSync } = await import("node:fs");
  const { setTimeout: wait } = await import("node:timers/promises");
  const endpoint = { url: env("URL") };
  const old = await SimpleDbClient.native(endpoint);
  const source = old.clusterIdentity!;
  await old.query("SELECT k FROM t");
  writeFileSync(env("READY"), "");
  while (!existsSync(env("RESUME"))) await wait(100);
  await assert.rejects(old.query("UPDATE t SET v=0"), GenerationMismatch);
  const fresh = await SimpleDbClient.native(endpoint);
  const receipt = await fresh.lookupReceipt(source, "query", "same", env("DIGEST"));
  assert.equal(receipt.source_lsn, BigInt(env("LSN")));
  assert.equal(fresh.lastLsn, 0);
  await fresh.query("SELECT k FROM t");
});
