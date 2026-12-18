# SimpleDB Official Java SDK (`io.simpledb.sdk`)

Zero-dependency JDK 17+ HTTP/2 & mTLS client for SimpleDB (`java.net.http.HttpClient`).

## Native Multi-Raft

Use `SimpleDbClient.nativeClient(opts)` to discover and bind the cluster before the first operation. On `GenerationMismatch`, stop using all sessions derived from that client, including open streams and transactions. Reconnect explicitly with a fresh client. Keep the source identity and idempotency key for ambiguous writes. Use `lookupReceipt(source, scope, key, digest)` to check a [receipt](../../docs/NATIVE_CLUSTER.md) without advancing the new session's watermark. An unknown outcome requires reconciliation before resubmission.

## Features
- Pure JDK 17+ HTTP/2 pooling & PEM TLS 1.3 / mTLS (`caCertPath`, `clientCertPath`, `clientKeyPath`)
- Automatic Read-Your-Writes `X-DB-Min-LSN` tracking (`AtomicLong`)
- Automatic UUID v4 `Idempotency-Key` & retry with exponential backoff on `409` / `429` / `503`
- `AutoCloseable` `SimpleDbTransaction` (automatic rollback on close if uncommitted) + `SAVEPOINT` helpers
- `query`, `queryBatch`, `txBatch`, `queryStream`, and `withTransaction`

## Build & Run Test
```bash
javac -d build src/main/java/io/simpledb/sdk/*.java src/test/java/io/simpledb/sdk/*.java
SIMPLEDB_URL=http://127.0.0.1:8000 java -cp build io.simpledb.sdk.SimpleDbClientTest
```
