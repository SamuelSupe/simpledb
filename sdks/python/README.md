# `simpledb-sdk` — Python SDK for SimpleDB

Zero-dependency Python 3.9+ HTTP/JSON OLTP client built purely on the Python standard library (`urllib.request`, `ssl`, `json`).

## Native Multi-Raft

Use `SimpleDbClient.native(url, **kwargs)` to discover and bind the cluster before the first operation. On `GenerationMismatch`, stop using all sessions derived from that client, including open streams and transactions. Reconnect explicitly with a fresh client. Keep the source identity and idempotency key for ambiguous writes. Use `lookup_receipt(source, scope, key, digest)` to check a [receipt](../../docs/NATIVE_CLUSTER.md) without advancing the new session's watermark. An unknown outcome requires reconciliation before resubmission.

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
res = db.query("SELECT * FROM orders WHERE id = ?", [1])  # automatic causal RYW via X-DB-Min-LSN

with db.transaction() as tx:
    tx.query("UPDATE accounts SET bal = bal - ? WHERE id = ?", [100, 1])
    tx.query("UPDATE accounts SET bal = bal + ? WHERE id = ?", [100, 2])
```


## Multiple statement results

With SimpleDB and the Python SDK at v1.9.3 or later, each `query()` call can submit a semicolon-separated script. Use `response.results` to read the statements in order, including DDL and DML acknowledgements. Single statements still expose `response.rows` directly.

```python
from simpledb_sdk import dbapi

with dbapi.connect("http://127.0.0.1:8000", autocommit=True) as conn:
    cur = conn.cursor()
    cur.execute("SELECT 'a;b' AS label; SELECT %s AS totalCount", (3,))
    assert cur.fetchone() == ("a;b",)
    assert cur.nextset() and cur.fetchone() == (3,)
    assert cur.nextset() is None
```

`nextset()` discards unread rows. If a statement fails, `execute()` raises immediately with a one-based `statement_index`. Later statements do not run. Earlier autocommit writes remain committed.

## SQLAlchemy

Install this package and SQLAlchemy 2.x in the application environment. SQLAlchemy discovers the HTTP dialect from the installed package.

```python
from sqlalchemy import create_engine, text

engine = create_engine("simpledb+http://127.0.0.1:8000/default", pool_pre_ping=True)
with engine.begin() as conn:
    rows = conn.execute(text("SELECT id FROM orders WHERE amount > :minimum"), {"minimum": 100})
    print(rows.all())
```

The URL username selects a tenant and its password supplies the API key. Add `?tls=true` for HTTPS. Each physical pooled connection owns an HTTP SQL session. A named lock survives a commit and a pool check-in. Release it explicitly before returning the connection to the pool. Closing the physical connection releases its locks. Supported SQLAlchemy isolation levels are `REPEATABLE READ`, `READ COMMITTED`, and `AUTOCOMMIT`.
