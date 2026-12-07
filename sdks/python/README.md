# `simpledb-sdk` — Python SDK for SimpleDB

Zero-dependency Python 3.9+ HTTP/JSON OLTP client built purely on the Python standard library (`urllib.request`, `ssl`, `json`).

## Features
- **Automatic Causal RYW (`X-DB-Min-LSN`)**: tracks `last_lsn` per session and passes `X-DB-Min-LSN` on subsequent reads.
- **Automatic Idempotency & Retry**: attaches UUID v4 `Idempotency-Key` on writes/commits and retries retryable errors (`409`, `429`, `503`) with exponential backoff.
- **Pythonic Transactions**: `with db.transaction() as tx:` auto-commits on clean exit and auto-rolls back on exception; `db.run_transaction(fn)` transparently retries deadlocks/conflicts.
- **Native TLS & mTLS**: configure `tls_ca_file`, `tls_client_cert`, and `tls_client_key` directly.

## Quick Start
```python
from simpledb_sdk import SimpleDbClient, Statement

db = SimpleDbClient(
    "https://127.0.0.1:8000",
    tenant="acme",
    api_key="smdb_rw_...",
    tls_ca_file="/etc/simpledb/ca.crt",
    tls_client_cert="/etc/simpledb/client.crt",
    tls_client_key="/etc/simpledb/client.key",
)

db.query("INSERT INTO orders (id, amount) VALUES (?, ?)", [1, 500])
res = db.query("SELECT * FROM orders WHERE id = ?", [1])  # causal RYW on Replica!

with db.transaction() as tx:
    tx.query("UPDATE accounts SET bal = bal - ? WHERE id = ?", [100, 1])
    tx.query("UPDATE accounts SET bal = bal + ? WHERE id = ?", [100, 2])
```
