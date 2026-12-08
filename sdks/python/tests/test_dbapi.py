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

    def test_json_default_and_readonly_dbapi_option(self):
        import datetime
        from decimal import Decimal
        from simpledb_sdk.client import _json_default

        self.assertEqual(_json_default(b"\xde\xad"), {"$smdb_hex": "dead"})
        self.assertEqual(_json_default(Decimal("1234567890123456.7890")), "1234567890123456.7890")
        self.assertEqual(_json_default(datetime.date(2026, 5, 1)), "2026-05-01")
        self.assertEqual(_json_default(datetime.datetime(2026, 5, 1, 10, 20, 30)), "2026-05-01 10:20:30")

        conn = dbapi.connect("http://127.0.0.1:1", read_only=True)
        self.assertTrue(conn.read_only)
        conn.close()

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


if __name__ == "__main__":
    unittest.main()
