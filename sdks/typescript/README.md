# `@simpledb/sdk` — TypeScript / Edge SDK for SimpleDB

Zero-dependency HTTP/JSON OLTP client using standard Web `fetch` and `crypto.randomUUID()`. Works out of the box in **Node 22/24+**, **Deno**, **Bun**, and **Cloudflare Workers**.

## Features
- **Automatic Causal RYW (`X-DB-Min-LSN`)**: tracks `lastLsn` per session and transparently sends `X-DB-Min-LSN` on reads so read replicas never serve stale writes.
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
// Automatically routes to a caught-up Replica using X-DB-Min-LSN:
const res = await db.query("SELECT * FROM orders WHERE id = ?", [1]);

await db.withTransaction(async (tx) => {
  await tx.query("UPDATE accounts SET bal = bal - ? WHERE id = ?", [100, 1]);
  await tx.query("UPDATE accounts SET bal = bal + ? WHERE id = ?", [100, 2]);
});
```
