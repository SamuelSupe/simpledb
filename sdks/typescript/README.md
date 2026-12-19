# `@simpledb/sdk` — TypeScript / Edge SDK for SimpleDB

Zero-dependency HTTP/JSON OLTP client using standard Web `fetch` and `crypto.randomUUID()`. Works out of the box in **Node 22/24+**, **Deno**, **Bun**, and **Cloudflare Workers**.

## Native Multi-Raft

Use `await SimpleDbClient.native({ url })` to discover and bind the cluster before the first operation. On `GenerationMismatch`, stop using all sessions derived from that client, including open streams and transactions. Reconnect explicitly with a fresh client. Keep the source identity and idempotency key for ambiguous writes. Use `lookupReceipt(source, scope, key, digest)` to check a [receipt](../../docs/NATIVE_CLUSTER.md) without advancing the new session's watermark. An unknown outcome requires reconciliation before resubmission.

## Features
- **Automatic Causal RYW (`X-DB-Min-LSN`)**: tracks `lastLsn` per session and transparently sends `X-DB-Min-LSN` on reads so subsequent queries never observe stale snapshots.
- **Automatic Idempotency & Retry**: generates UUID v4 `Idempotency-Key` headers for writes/commits and retries retryable errors (`409`, `429`, `503`) with exponential backoff.
- **Full SimpleDB Protocol**: `query()`, `queryBatch()`, `txBatch()`, `queryStream()` (NDJSON async generator), `beginTx()`, `withTransaction()` (auto-commit/rollback/retry), and Admin Diagnostics helpers.

## Quick Start
```ts
import { SimpleDbClient } from "@simpledb/sdk";

const db = new SimpleDbClient({
  url: "https://127.0.0.1:8000",
  tenant: "acme",
  apiKey: process.env.SIMPLEDB_API_KEY,
});

await db.query("INSERT INTO orders (id, amount) VALUES (?, ?)", [1, 500]);
// Automatically sends X-DB-Min-LSN for causal Read-Your-Writes consistency:
const res = await db.query("SELECT * FROM orders WHERE id = ?", [1]);

await db.withTransaction(async (tx) => {
  await tx.query("UPDATE accounts SET bal = bal - ? WHERE id = ?", [100, 1]);
  await tx.query("UPDATE accounts SET bal = bal + ? WHERE id = ?", [100, 2]);
});
```
