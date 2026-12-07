# SimpleDB Official Java SDK (`io.simpledb.sdk`)

Zero-dependency JDK 17+ HTTP/2 & mTLS client for SimpleDB (`java.net.http.HttpClient`).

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
