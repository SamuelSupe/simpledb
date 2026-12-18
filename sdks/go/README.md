# SimpleDB Official Go SDK (`github.com/simpledb/simpledb-go`)

Zero-dependency Go 1.22+ HTTP/2 & mTLS client for SimpleDB.

## Native Multi-Raft

Use `NewNativeClient(ctx, cfg)` to discover and bind the cluster before the first operation. On `*GenerationMismatch`, stop using all sessions derived from that client, including open streams and transactions. Reconnect explicitly with a fresh client. Keep the source identity and idempotency key for ambiguous writes. Use `LookupReceipt(ctx, source, scope, key, digest)` to check a [receipt](../../docs/NATIVE_CLUSTER.md) without advancing the new session's watermark. An unknown outcome requires reconciliation before resubmission.

## Features
- Native HTTP/2 connection pooling & TLS 1.3 / mTLS (`CACertPath`, `ClientCertPath`, `ClientKeyPath`)
- Automatic Read-Your-Writes `X-DB-Min-LSN` tracking (`atomic.Uint64`)
- Automatic UUID v4 `Idempotency-Key` + exponential backoff retries on `409` / `429` / `503`
- `Query`, `QueryBatch` (1-RTT pipelined), `TxBatch` (1-RTT atomic tx), `QueryStream` (NDJSON streaming)
- Interactive `BeginTx` & `WithTransaction` with `SAVEPOINT` / `ROLLBACK TO SAVEPOINT` / `RELEASE SAVEPOINT`

## Usage
```go
client, err := simpledb.NewClient(simpledb.Config{
    URL:    "https://127.0.0.1:8000",
    Tenant: "acme",
    APIKey: "sk_...",
    CACertPath:     "/path/to/ca.crt",
    ClientCertPath: "/path/to/client.crt",
    ClientKeyPath:  "/path/to/client.key",
})
res, err := client.Query(ctx, "SELECT * FROM users WHERE id = ?", []any{1}, nil)
```
