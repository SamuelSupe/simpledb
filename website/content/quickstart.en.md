Start a temporary database on one node, open SimpleDB Studio and run your first HTTP query. You do not need etcd or another coordination service.

## 1. Build the server

Install a stable Rust toolchain with Edition 2024 support, a C compiler, CMake, the Protobuf compiler and its development libraries. If you already have the source, run just the last command from the repository root.

```bash
git clone https://github.com/SamuelSupe/simpledb.git
cd simpledb
cargo build --release --locked --bin simpledb --bin simpledb-cli
```

## 2. Start a single node

```bash
./target/release/simpledb standalone \
  --listen 127.0.0.1:8000 \
  --storage memory://
```

Open [SimpleDB Studio](http://127.0.0.1:8000/ui) or the [interactive API reference](http://127.0.0.1:8000/v1/docs) on the same machine. Leave the server running and open another terminal for the next step.

> The `memory://` backend loses its data on restart. To retain data across process restarts, use `file:///tmp/simpledb-demo` or choose a persistent directory or object store from the [storage URI reference](docs/concepts.html#part-2).

## 3. Run your first query

```bash
curl -s http://127.0.0.1:8000/v1/query \
  -H 'Content-Type: application/json' \
  -d '{"sql":"SELECT 1 + 1 AS result"}'
```

Check that the response contains `[[2]]` in the `rows` field. You can also open a new tab in Studio, enter `SELECT 1 + 1 AS result` and click **Run**. See the [Studio console guide](docs/studio.html) for connection settings, parameter binding and result exports.

## 4. Write and read JSON

Run these statements in order in Studio. The last statement should return the city name `Shanghai`.

```sql
CREATE TABLE users (
  id BIGINT PRIMARY KEY,
  profile JSON
);

INSERT INTO users VALUES (1, '{"city":"Shanghai"}');
SELECT profile->>'$.city' AS city FROM users WHERE id = 1;
```

Read [SQL and JSONB](docs/sql.html) for indexes and transactions, or use the [MySQL proxy](docs/proxy.html) with an existing client. Press `Ctrl+C` in the server terminal when you finish.
