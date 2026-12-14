import os
import types
import unittest

from simpledb_sdk import SimpleDbDialect, dbapi


class TestDbApiAndSqlAlchemyDialect(unittest.TestCase):
    def test_placeholder_conversion_preserves_quoted_strings(self):
        from simpledb_sdk.client import _looks_like_write
        sql = "SELECT * FROM t /* keep %s */ WHERE a = %s AND note = '100%% %s kept' AND b = %s # %s hash\n-- %s comment"
        converted = dbapi.convert_format_placeholders(sql)
        self.assertEqual(
            converted,
            "SELECT * FROM t /* keep %s */ WHERE a = ? AND note = '100%% %s kept' AND b = ? # %s hash\n-- %s comment",
        )
        self.assertFalse(_looks_like_write("/* leading comment */ SELECT 1"))
        self.assertTrue(_looks_like_write("-- comment\nINSERT INTO t VALUES (1)"))
        self.assertFalse(_looks_like_write("(SELECT 1)"))
        self.assertTrue(_looks_like_write("/*!50000 INSERT INTO t VALUES (1) */"))
        self.assertTrue(_looks_like_write("SELECT * FROM t FOR\nUPDATE"))
        self.assertTrue(_looks_like_write("SELECT * FROM t LOCK\nIN  SHARE\tMODE"))
        self.assertFalse(_looks_like_write("SELECT --1"))
        self.assertFalse(_looks_like_write("/*+ MAX_EXECUTION_TIME(100) */ SELECT 1"))
        self.assertTrue(_looks_like_write("/*!50000*/ INSERT INTO t VALUES (1)"))
        self.assertFalse(_looks_like_write("/*!50000 */ SELECT 1"))
        self.assertTrue(_looks_like_write("@@@ unknown"))
        self.assertFalse(_looks_like_write("   /* comment only */ "))
        self.assertEqual(dbapi.convert_format_placeholders("SELECT a--b, %s"), "SELECT a--b, ?")
        self.assertEqual(dbapi.convert_format_placeholders("/*!50000 SELECT %s */"), "/*!50000 SELECT ? */")

        # Cursor.execute with parameters=None must not rewrite %s / %% literals
        seen_sql = []
        conn = dbapi.connect("http://127.0.0.1:1", autocommit=True)
        try:
            def fake_exec(s, p):
                seen_sql.append((s, p))
                from simpledb_sdk.client import QueryResult
                return QueryResult(columns=[], rows=[], rows_affected=0, last_insert_id=None, lsn=1, node_role="primary", execution_ms=0.1)
            conn._execute_raw = fake_exec
            cur = conn.cursor()
            cur.execute("SELECT 10 % 3, '100%% %s'")
            self.assertEqual(seen_sql[-1], ("SELECT 10 % 3, '100%% %s'", []))
            cur.execute("SELECT %s WHERE x LIKE '%%foo%%'", (42,))
            self.assertEqual(seen_sql[-1], ("SELECT ? WHERE x LIKE '%foo%'", [42]))
        finally:
            conn.close()

    def test_json_default_and_readonly_dbapi_option(self):
        import datetime
        from decimal import Decimal
        from simpledb_sdk.client import _json_default

        self.assertEqual(_json_default(b"\xde\xad"), {"$smdb_hex": "dead"})
        self.assertEqual(_json_default(Decimal("1234567890123456.7890")), {"$smdb_decimal": "1234567890123456.7890"})
        self.assertEqual(_json_default(datetime.date(2026, 5, 1)), {"$smdb_date": "2026-05-01"})
        self.assertEqual(_json_default(datetime.datetime(2026, 5, 1, 10, 20, 30)), {"$smdb_timestamp": "2026-05-01 10:20:30"})

        conn = dbapi.connect("http://127.0.0.1:1", read_only=True)
        self.assertTrue(conn.read_only)
        conn.close()

    def test_v17_dbapi_errno_transport_wrapping_tx_exit_and_sqlalchemy_hooks(self):
        import urllib.error
        from simpledb_sdk.client import SimpleDbClient, SimpleDbError, SimpleDbTransaction

        # 1. _map_error sets .errno and .sqlstate; SQLAlchemy _extract_error_code reads .errno
        mapped = dbapi._map_error(SimpleDbError(409, 1062, "23000", "dup key"))
        self.assertIsInstance(mapped, dbapi.IntegrityError)
        self.assertEqual(getattr(mapped, "errno", None), 1062)
        self.assertEqual(getattr(mapped, "sqlstate", None), "23000")

        dialect = SimpleDbDialect()
        self.assertEqual(dialect._detect_charset(None), "utf8mb4")
        self.assertEqual(dialect._extract_error_code(mapped), 1062)

        # 2. Transport errors (URLError / OSError) map to DB-API OperationalError (not raw stdlib exceptions)
        conn = dbapi.connect("http://127.0.0.1:1", autocommit=True)
        try:
            def raise_url_err(s, p):
                raise urllib.error.URLError("connection refused")
            conn._execute_raw = raise_url_err
            cur = conn.cursor()
            with self.assertRaises(dbapi.OperationalError) as ctx:
                cur.execute("SELECT 1")
            self.assertEqual(getattr(ctx.exception, "errno", None), 2013)

            # ping() / do_ping() behavior
            conn._client.health = lambda: {"status": "ok"}
            self.assertTrue(dialect.do_ping(conn))

            def fail_health():
                raise urllib.error.URLError("down")
            conn._client.health = fail_health
            self.assertFalse(dialect.do_ping(conn))
        finally:
            conn.close()

        # 3. SimpleDbTransaction.__exit__ rolls back when commit() fails with non-terminal error (e.g. 409)
        rolled_back = []
        cli = SimpleDbClient("http://127.0.0.1:1")
        tx = SimpleDbTransaction(cli, "tx-leak-test", 1, 30)
        def fail_commit():
            raise SimpleDbError(409, 1213, "40001", "serialization conflict")
        def fake_rollback():
            rolled_back.append(tx.tx_id)
            tx._finished = True
        tx.commit = fail_commit
        tx.rollback = fake_rollback
        with self.assertRaises(SimpleDbError):
            with tx:
                pass
        self.assertEqual(rolled_back, ["tx-leak-test"])

    def test_sqlalchemy_dialect_connect_args(self):
        dialect = SimpleDbDialect()
        self.assertIs(dialect.import_dbapi(), dbapi)
        fake_url = types.SimpleNamespace(
            host="127.0.0.1",
            port=19080,
            username="acme",
            password="sk_secret",
            database="app",
            query={"tls": "true", "ca_cert": "/tmp/ca.pem"},
        )
        args, kwargs = dialect.create_connect_args(fake_url)
        self.assertEqual(args, ["https://127.0.0.1:19080"])
        self.assertEqual(kwargs["tenant"], "acme")
        self.assertEqual(kwargs["database"], "app")
        self.assertEqual(kwargs["api_key"], "sk_secret")
        self.assertEqual(kwargs["ca_cert"], "/tmp/ca.pem")

        # url.query = None must not raise AttributeError
        none_query_url = types.SimpleNamespace(
            host="127.0.0.1", port=8000, username=None, password=None, database=None, query=None
        )
        args2, kwargs2 = dialect.create_connect_args(none_query_url)
        self.assertEqual(args2, ["http://127.0.0.1:8000"])
        self.assertEqual(kwargs2["tenant"], "default")

    def test_v18_top_level_only_envelopes_oserror_retry_tx_batch_min_lsn_and_dbapi_fixes(self):
        import datetime
        import json
        from decimal import Decimal
        from simpledb_sdk.client import SimpleDbClient, SimpleDbError, SimpleDbTransaction, Statement, _encode_params

        # 1. Nested JSON documents must NOT receive $smdb_* envelopes while top-level scalar params DO
        encoded = _encode_params([
            Decimal("12.34"),
            b"\xab\xcd",
            datetime.datetime(2026, 5, 1, 10, 20, 30),
            {
                "price": Decimal("12.34"),
                "raw": b"\xab\xcd",
                "createdAt": datetime.datetime(2026, 5, 1, 10, 20, 30),
                "day": datetime.date(2026, 5, 1),
                "arr": [Decimal("9.99"), datetime.date(2026, 5, 2)],
            },
        ])
        self.assertEqual(encoded[0], {"$smdb_decimal": "12.34"})
        self.assertEqual(encoded[1], {"$smdb_hex": "abcd"})
        self.assertEqual(encoded[2], {"$smdb_timestamp": "2026-05-01 10:20:30"})
        nested_json = json.dumps(encoded[3])
        self.assertNotIn("$smdb_", nested_json)
        self.assertEqual(encoded[3]["price"], "12.34")
        self.assertEqual(encoded[3]["raw"], "abcd")
        self.assertEqual(encoded[3]["createdAt"], "2026-05-01 10:20:30")
        self.assertEqual(encoded[3]["day"], "2026-05-01")
        self.assertEqual(encoded[3]["arr"], ["9.99", "2026-05-02"])

        # 2. tx_batch attaches x-db-min-lsn when last_lsn > 0
        cli = SimpleDbClient("http://127.0.0.1:1")
        cli.observe_lsn(42)
        captured_hdrs = {}
        def fake_req(method, path, extra, body, *, allow_retry, is_admin=False):
            captured_hdrs.update(extra or {})
            return {"results": [], "commit_lsn": 43, "duration_ms": 0.1}
        cli._request_json = fake_req
        cli.tx_batch([Statement("INSERT INTO t VALUES (?)", [1])])
        self.assertEqual(captured_hdrs.get("x-db-min-lsn"), "42")

        # 3. SimpleDbTransaction.commit() retries on OSError (e.g. ConnectionResetError)
        attempts = [0]
        def flaky_commit(method, path, extra, body, *, allow_retry, is_admin=False):
            attempts[0] += 1
            if attempts[0] == 1:
                raise ConnectionResetError("peer reset")
            return {"commit_lsn": 50}
        cli._request_json = flaky_commit
        tx = SimpleDbTransaction(cli, "tx-oserr", 43, 30)
        self.assertEqual(tx.commit(), 50)
        self.assertEqual(attempts[0], 2)

        # 4. DB-API read_only blocks writes in autocommit, autocommit=True commits open tx, rollback(404) is no-op
        ro_conn = dbapi.connect("http://127.0.0.1:1", autocommit=True, read_only=True)
        try:
            with self.assertRaises(dbapi.OperationalError):
                ro_conn.cursor().execute("INSERT INTO t VALUES (1)")
        finally:
            ro_conn.close()

        ac_conn = dbapi.connect("http://127.0.0.1:1", autocommit=False)
        committed = [0]
        fake_tx = SimpleDbTransaction(cli, "tx-ac", 50, 30)
        fake_tx.commit = lambda: (committed.__setitem__(0, committed[0] + 1), setattr(fake_tx, "_finished", True))
        ac_conn._tx = fake_tx
        ac_conn.autocommit = True
        self.assertEqual(committed[0], 1)
        self.assertIsNone(ac_conn._tx)

        tx_404 = SimpleDbTransaction(cli, "tx-404", 50, 30)
        def raise_404():
            raise SimpleDbError(404, 1105, "HY000", "tx not found")
        tx_404.rollback = raise_404
        ac_conn._tx = tx_404
        ac_conn.rollback()  # Must not raise on 404
        ac_conn.close()

    def test_v19_nonfinite_rejection_large_int_dead_tx_and_executemany_chunking(self):
        from decimal import Decimal
        from simpledb_sdk.client import (
            BatchTxResult,
            QueryBatchResult,
            QueryResult,
            SimpleDbError,
            SimpleDbTransaction,
            _encode_param,
        )

        # 1. Non-finite float & Decimal rejected client-side (never silently stored as NULL or raw envelope!)
        for bad in (float("nan"), float("inf"), float("-inf"), Decimal("NaN"), Decimal("Infinity"), Decimal("-Infinity")):
            with self.assertRaises(ValueError):
                _encode_param(bad)
        with self.assertRaises(ValueError):
            _encode_param({"a": float("nan")})
        with self.assertRaises(ValueError):
            _encode_param({"a": Decimal("NaN")})

        # 2. Large Python int outside i64 encoded with $smdb_decimal (no float64 truncation!)
        huge = 10**20 + 123
        self.assertEqual(_encode_param(huge), {"$smdb_decimal": str(huge)})
        below_min = -(1 << 63) - 1
        self.assertEqual(_encode_param(below_min), {"$smdb_decimal": str(below_min)})
        self.assertEqual(_encode_param((1 << 63) - 1), (1 << 63) - 1)
        self.assertEqual(_encode_param(-(1 << 63)), -(1 << 63))

        # 3. DB-API Connection._execute_raw clears dead 404 TransactionNotFound (1305/25000)
        #    while preserving live transaction on ordinary 404 SQL errors (e.g. TableNotFound 1146/42S02)
        conn = dbapi.connect("http://127.0.0.1:1", autocommit=False)
        try:
            begun = [0]
            tx1_calls = [0]
            def fake_begin_tx(read_only=False, isolation=None):
                begun[0] += 1
                tx = SimpleDbTransaction(conn._client, f"tx-{begun[0]}", 10, 30)
                if begun[0] == 1:
                    def fake_tx1_query(sql, params=None):
                        tx1_calls[0] += 1
                        if tx1_calls[0] == 1:
                            raise SimpleDbError(404, 1146, "42S02", "table 'missing' not found")
                        if tx1_calls[0] == 2:
                            return QueryResult(columns=[{"name": "c", "type": "INT"}], rows=[[7]], rows_affected=0, last_insert_id=None, lsn=10, node_role="primary", execution_ms=0.1)
                        raise SimpleDbError(404, 1305, "25000", "transaction not found or expired: tx-1")
                    tx.query = fake_tx1_query
                else:
                    tx.query = lambda sql, params=None: QueryResult(columns=[{"name": "c", "type": "INT"}], rows=[[1]], rows_affected=0, last_insert_id=None, lsn=11, node_role="primary", execution_ms=0.1)
                return tx
            conn._client.begin_tx = fake_begin_tx
            cur = conn.cursor()
            with self.assertRaises(dbapi.ProgrammingError):
                cur.execute("SELECT * FROM missing")
            self.assertIsNotNone(conn._tx, "404 TableNotFound must NOT abandon active server transaction")
            self.assertEqual(begun[0], 1)
            cur.execute("SELECT 7")
            self.assertEqual(begun[0], 1, "subsequent query must stay in same live transaction")
            self.assertEqual(cur.fetchone(), (7,))

            with self.assertRaises(dbapi.OperationalError):
                cur.execute("SELECT 1")
            self.assertIsNone(conn._tx, "404 TransactionNotFound (1305/25000) must clear dead transaction")
            cur.execute("SELECT 1")
            self.assertEqual(begun[0], 2)
            self.assertEqual(cur.fetchone(), (1,))
            conn._tx._finished = True
        finally:
            conn._tx = None
            conn.close()

        # 3b. admin_diagnostics percent-encodes path segment to prevent traversal
        from simpledb_sdk.client import SimpleDbClient
        cli_enc = SimpleDbClient("http://127.0.0.1:1", admin_token="adm")
        captured_paths = []
        def fake_req(method, path, extra_headers=None, body=None, allow_retry=False, is_admin=False):
            captured_paths.append(path)
            return {}
        cli_enc._request_json = fake_req
        cli_enc.admin_diagnostics("../tenants")
        self.assertEqual(captured_paths, ["/v1/admin/diagnostics/..%2Ftenants"])

        # 4. DB-API executemany chunks >4096 rows and uses query_batch for read-only SELECTs
        conn_chunk = dbapi.connect("http://127.0.0.1:1", autocommit=True)
        try:
            batch_sizes = []
            def fake_tx_batch(stmts):
                batch_sizes.append(len(stmts))
                return BatchTxResult(
                    results=[QueryResult(columns=[], rows=[], rows_affected=1, last_insert_id=None, lsn=1, node_role="primary", execution_ms=0.1) for _ in stmts],
                    commit_lsn=1,
                    duration_ms=0.1,
                )
            conn_chunk._client.tx_batch = fake_tx_batch
            cur = conn_chunk.cursor()
            cur.executemany("INSERT INTO t VALUES (%s)", [(i,) for i in range(4500)])
            self.assertEqual(cur.rowcount, 4500)
            self.assertTrue(all(sz <= 1000 for sz in batch_sizes), f"expected <=1000 chunk sizes, got {batch_sizes}")
            self.assertEqual(sum(batch_sizes), 4500)
        finally:
            conn_chunk.close()

        conn_ro = dbapi.connect("http://127.0.0.1:1", autocommit=True, read_only=True)
        try:
            qb_called = [0]
            def fake_query_batch(stmts):
                qb_called[0] += len(stmts)
                return QueryBatchResult(
                    results=[QueryResult(columns=[], rows=[[1]], rows_affected=0, last_insert_id=None, lsn=1, node_role="primary", execution_ms=0.1) for _ in stmts],
                    lsn=1,
                    node_role="primary",
                    duration_ms=0.1,
                )
            conn_ro._client.query_batch = fake_query_batch
            conn_ro.cursor().executemany("SELECT %s", [(1,), (2,)])
            self.assertEqual(qb_called[0], 2)
        finally:
            conn_ro.close()

    @unittest.skipUnless(os.environ.get("SIMPLEDB_URL"), "SIMPLEDB_URL not set")
    def test_live_script_results_and_errors(self):
        url = os.environ["SIMPLEDB_URL"]
        with dbapi.connect(url, autocommit=True) as conn:
            cur = conn.cursor()
            cur.execute("DROP TABLE IF EXISTS py_script; CREATE TABLE py_script(id INT PRIMARY KEY, val TEXT);"
                        "INSERT INTO py_script VALUES (1,'a;b'), (2,'b'), (3,'c');")
            self.assertTrue(cur.nextset())
            self.assertTrue(cur.nextset())
            self.assertEqual(cur.rowcount, 3)
            self.assertIsNone(cur.nextset())
            cur.execute("SELECT * FROM py_script WHERE id > %s ORDER BY id LIMIT 2;"
                        "SELECT COUNT('*') AS `totalCount` FROM py_script WHERE id > %s", (0, 1))
            self.assertEqual(cur.fetchone(), (1, "a;b"))
            self.assertTrue(cur.nextset())  # discard the unread second row
            self.assertEqual(cur.description[0][0], "totalCount")
            self.assertEqual(cur.fetchall(), [(2,)])
            self.assertIsNone(cur.nextset())
            cur.execute("SELECT 1; SELECT 2")
            with self.assertRaises(dbapi.IntegrityError) as err:
                cur.execute("SELECT 1; INSERT INTO py_script VALUES (1,'dup'); DELETE FROM py_script")
            self.assertEqual((err.exception.errno, err.exception.statement_index), (1062, 2))
            self.assertIsNone(cur.nextset())
        with dbapi.connect(url, autocommit=True, read_only=True) as conn:
            cur = conn.cursor()
            with self.assertRaises(dbapi.OperationalError):
                cur.execute("SELECT 1; /* ; */ DELETE FROM py_script")
            cur.execute("SELECT 'a;b'; SELECT COUNT(*) FROM py_script")
            self.assertTrue(cur.nextset())
            self.assertEqual(cur.fetchone(), (3,))

    @unittest.skipUnless(os.environ.get("SIMPLEDB_URL"), "SIMPLEDB_URL not set")
    def test_live_dbapi_crud_executemany_commit_rollback(self):
        url = os.environ["SIMPLEDB_URL"]
        with dbapi.connect(url, autocommit=True) as conn:
            cur = conn.cursor()
            cur.execute("DROP TABLE IF EXISTS py_dbapi_users")
            cur.execute("CREATE TABLE py_dbapi_users (id INT PRIMARY KEY, name VARCHAR(64), score INT)")
            cur.executemany(
                "INSERT INTO py_dbapi_users VALUES (%s, %s, %s)",
                [(1, "Alice", 90), (2, "Bob", 80), (3, "Cara", 95)],
            )
            self.assertEqual(cur.rowcount, 3)

        # Transactional rollback + commit via DBAPI 2.0 Connection
        conn = dbapi.connect(url, autocommit=False)
        try:
            cur = conn.cursor()
            cur.execute("INSERT INTO py_dbapi_users VALUES (%s, %s, %s)", (4, "RolledBack", 1))
            conn.rollback()

            cur.execute("UPDATE py_dbapi_users SET score = %s WHERE id = %s", (99, 1))
            conn.commit()

            cur.execute("SELECT id, name, score FROM py_dbapi_users ORDER BY id")
            self.assertEqual([d[0] for d in cur.description], ["id", "name", "score"])
            self.assertEqual(cur.description[0][1], "INT")
            first = cur.fetchone()
            self.assertEqual(first, (1, "Alice", 99))
            rest = cur.fetchall()
            self.assertEqual(rest, [(2, "Bob", 80), (3, "Cara", 95)])
        finally:
            conn.close()

    @unittest.skipUnless(os.environ.get("SIMPLEDB_URL"), "SIMPLEDB_URL not set")
    def test_live_sqlalchemy_types_transactions_and_named_locks(self):
        from datetime import datetime
        from decimal import Decimal
        from uuid import uuid4
        from urllib.parse import urlparse
        try:
            from sqlalchemy import Column, DateTime, Integer, JSON, LargeBinary, MetaData, Numeric, Table, create_engine, func, select, text
        except ImportError:
            self.skipTest("SQLAlchemy not installed")
        from simpledb_sdk import register_sqlalchemy_dialect

        register_sqlalchemy_dialect()
        endpoint = urlparse(os.environ["SIMPLEDB_URL"])
        tls = "?tls=true" if endpoint.scheme == "https" else ""
        engine = create_engine(f"simpledb+http://{endpoint.netloc}/default{tls}", pool_pre_ping=True)
        self.addCleanup(engine.dispose)
        name = "orm_" + uuid4().hex
        metadata = MetaData()
        table = Table(name, metadata, Column("id", Integer, primary_key=True), Column("payload", LargeBinary),
                      Column("doc", JSON), Column("amount", Numeric(38, 12)), Column("ts", DateTime))
        now = datetime(2026, 1, 15, 10, 30, 45)
        amount = Decimal("12345678901234567890123456.123456789012")
        metadata.create_all(engine, checkfirst=False)
        self.addCleanup(metadata.drop_all, engine, checkfirst=False)
        with engine.connect() as a, engine.connect() as b:
            a = a.execution_options(isolation_level="REPEATABLE READ")
            a.execute(table.insert(), {"payload": b"\xff\xc3\xa9", "doc": {"scope": [2]}, "amount": amount, "ts": now})
            self.assertEqual(a.execute(select(table.c.payload, table.c.doc, table.c.amount, table.c.ts,
                                              func.length(table.c.payload))).one(),
                             (b"\xff\xc3\xa9", {"scope": [2]}, amount, now, 3))
            self.assertEqual(a.execute(select(func.sum(table.c.amount)).group_by(table.c.id)).scalar_one(), amount)
            acquire = text("SELECT GET_LOCK(:name, 0)")
            self.assertEqual(a.execute(acquire, {"name": name}).scalar_one(), 1)
            a.rollback()
            self.assertIsNone(b.execute(select(table.c.id)).first())
            self.assertEqual(b.execute(acquire, {"name": name}).scalar_one(), 0)
            a.invalidate()
            self.assertEqual(b.execute(acquire, {"name": name}).scalar_one(), 1)


if __name__ == "__main__":
    unittest.main()
