SimpleDB v2.3.0 adds a standalone MySQL v10 protocol proxy. Use the mysql CLI, JDBC, mysql2 or PyMySQL to connect. The proxy translates the wire protocol. See [SQL and JSONB](docs/sql.html) for the SQL features the engine supports.

## Build and run the proxy

Follow the [quick start](docs/) to run a server at `127.0.0.1:8000`. Use a source checkout that includes `simpledb-mysql-proxy` (v2.3.0 or later). Open another terminal at the repository root.

```bash
cargo build --release --locked --bin simpledb-mysql-proxy
./target/release/simpledb-mysql-proxy \
  --listen 127.0.0.1:3306 \
  --admin-listen 127.0.0.1:9306 \
  --upstream http://127.0.0.1:8000
```

## Connect a MySQL client

This example assumes a local development server with the default quick start settings.

```bash
mysql -h 127.0.0.1 -P 3306 -u root --protocol=TCP \
  -e "SELECT VERSION(), 1 + 1;"
```

Clients connect on port `3306`. The management listener on port `9306` serves `/health`, `/ready` and `/metrics`. If a port is in use, update both the listener and the corresponding client.

## Connect to a native cluster

Use `--require-native` to require cluster identity discovery. Point `--upstream` at the SQL service and use `--upstream-tls-ca` to supply the CA file. Interactive transactions need the upstream session to stay on the same node.

The proxy reads `/v1/identity` at connection time and pins the cluster UUID and generation. A generation change closes old connections. For writes with an unknown outcome, [check the transaction receipt](docs/cluster.html#part-10) before retrying. Since v2.5.0, the proxy negotiates compact binary response framing (`Accept: application/x-simpledb-bin`) with compatible servers for single-statement queries and falls back transparently to JSON for errors, scripts, or older servers. Since v2.5.1, on Native Multi-Raft clusters the proxy also caches `/v1/topology/routes` to route single-partition reads, writes, and lazy `BEGIN` interactive transactions directly to the owning partition's Raft leader, and sends `X-DB-No-Receipt: 1` to avoid synthetic receipt overhead on non-idempotent MySQL traffic. Since v2.5.2, the proxy aligns all conditional comments (`/*!...*/`) with the upstream SQL parser, ensures `ro_user` connections cannot be overridden by `START TRANSACTION READ WRITE`, accounts per-parameter memory overhead on `COM_STMT_SEND_LONG_DATA`, and normalizes SQL literals in slow-query logs. See [Kubernetes operations](docs/kubernetes.html) for deployment details.

Since v2.5.5, the proxy and server report unified MySQL 8.4 compatibility (`8.4.4-SimpleDB-...`) with lossless `SDB3`/`SDM2` binary framing (covering single-statement and multi-statement results plus 64 MiB `SDQ1` binary parameter uploads), real AST + Schema-Binder `/v1/prepare` with prepare-time RBAC and table validation returning enriched `ColumnDefinition41` metadata, unmodified `mysqldump 8.4.8 --single-transaction` compatibility (including `SHOW COLUMNS` and `LOCK TABLES READ` on views), safe streaming `COM_STMT_FETCH` cursors, atomic streaming `LOAD DATA LOCAL INFILE` (`SET`/`@var`/`PARTITION`), dynamic `SHOW SESSION/GLOBAL VARIABLES` overlays with accurate `USER()`/`CURRENT_USER()` host splitting, and structured `X-SimpleDB-Error-Kind` / `ErrorBody.kind` headers for deterministic failover, session self-healing and deadlock cleanup.

Since v2.5.6, the proxy and server add full-stack security and resource-isolation hardening: `COM_PROCESS_KILL` / `KILL` enforces upstream RBAC (rejecting cross-principal `ro_user` kills with `1095` and requiring upstream authorization before dropping local TCP); `NO_BACKSLASH_ESCAPES` lexing/splitting and multi-statement variable rewrites stay aligned end-to-end; `SDQ1` bounds parameter count (`<= 65,536`) and `CELL_WIDE_DECIMAL` (`<= 512` bytes / 65 digits); `LOAD DATA LOCAL INFILE` parses incrementally per batch with `net_read_timeout`, rollback-before-drain error handling and `transaction_read_only` checks; server-side cursors enforce per-connection count (16), per-connection/global RAM (64/256 MiB) and dedicated 120s idle (`cursor_idle_timeout_secs`) limits; upstream `@user_vars` enforce an 8 MiB per-session quota under `TenantMemRegistry`; forwarded `x-db-client-host` / `x-db-conn-id` headers require trusted callers (`CallerTrust` / `SIMPLEDB_TRUSTED_PROXY_IPS`), and `/v1/metrics` fails closed when auth/OIDC is enabled without a metrics token.

Since v2.6.0, the proxy and SQL engine share a unified zero-allocation `sql_lex` lexer, `POST /v1/prepare` returns an AST-derived `route_template` for direct leader routing of prepared statements, and `GET /v1/topology/routes` expands direct partition-leader routing to multi-type (`Int64`, `UInt64`, collation-normalized `String`, `Bytes`, `Date`, `Timestamp`, `Decimal`, `Bool`) and composite partition keys (`HASH`, `KEY`, `RANGE`, `RANGE COLUMNS`, `LIST` / `LIST COLUMNS`), alongside wired `div_precision_increment`, `ERROR_FOR_DIVISION_BY_ZERO`, `lock_wait_timeout`, and honest `Note(1235)` warnings.
