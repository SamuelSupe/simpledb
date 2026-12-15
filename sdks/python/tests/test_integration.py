from __future__ import annotations

import http.server
import json
import os
import sys
import threading
import unittest
import urllib.error

sys.path.insert(0, os.path.abspath(os.path.join(os.path.dirname(__file__), "..")))

from simpledb_sdk import RetryPolicy, SimpleDbClient, SimpleDbError, Statement


class TestSimpleDbPythonSdk(unittest.TestCase):
    @unittest.skipUnless(os.environ.get("SIMPLEDB_DISTRIBUTED_URL"), "distributed Router not set")
    def test_mixed_watermarks(self) -> None:
        db = SimpleDbClient(os.environ["SIMPLEDB_DISTRIBUTED_URL"])
        db.query("DROP TABLE IF EXISTS py_watermarks")
        db.query("CREATE TABLE py_watermarks (id BIGINT PRIMARY KEY) PARTITION BY HASH(id) PARTITIONS 3")
        db.query("INSERT INTO py_watermarks VALUES (17)")
        ts = db.last_global_ts
        self.assertGreater(ts, 0)
        self.assertEqual(db.query("SELECT 7").rows, [[7]])
        self.assertEqual(db.query("SELECT id FROM py_watermarks").rows, [[17]])
        self.assertGreaterEqual(db.last_global_ts, ts)
        self.assertEqual(db.query("SELECT 8").rows, [[8]])
        self.assertLess(db.last_lsn, ts)
        db.query("DROP TABLE py_watermarks")

    @unittest.skipUnless(os.environ.get("SIMPLEDB_URL"), "SIMPLEDB_URL not set")
    def test_full_oltp_causal_ryw_batch_stream_and_tx_context_manager(self) -> None:
        db = SimpleDbClient(
            os.environ["SIMPLEDB_URL"],
            admin_token=os.environ.get("SIMPLEDB_ADMIN_TOKEN", "adm-secret"),
        )
        health = db.health()
        self.assertEqual(health["status"], "ok")

        db.query("DROP TABLE IF EXISTS py_orders")
        db.query("CREATE TABLE py_orders (id BIGINT PRIMARY KEY, item VARCHAR(64), qty BIGINT, meta JSON)")

        replica_reads = 0
        for i in range(1, 9):
            w = db.query(
                "INSERT INTO py_orders (id, item, qty, meta) VALUES (?, ?, ?, ?)",
                [i, f"py_{i}", i * 10, json.dumps({"tier": "vip" if i % 2 == 0 else "std"})],
            )
            self.assertEqual(w.node_role, "primary")
            self.assertGreaterEqual(db.last_lsn, w.lsn)

            r = db.query("SELECT item, qty, meta->>'$.tier' FROM py_orders WHERE id = ?", [i])
            self.assertEqual(r.rows[0], [f"py_{i}", i * 10, "vip" if i % 2 == 0 else "std"])
            if r.node_role == "replica":
                replica_reads += 1
        self.assertGreaterEqual(replica_reads, 4, f"expected majority replica RYW reads, got {replica_reads}/8")

        # Pipelined read-only query_batch -> Replica
        batch = db.query_batch([
            Statement("SELECT qty FROM py_orders WHERE id = ?", [1]),
            Statement("SELECT qty FROM py_orders WHERE id = ?", [8]),
        ])
        self.assertEqual(batch.node_role, "replica")
        self.assertEqual(batch.results[0].rows[0][0], 10)
        self.assertEqual(batch.results[1].rows[0][0], 80)

        # Atomic 1-RTT tx_batch
        txb = db.tx_batch([
            Statement("UPDATE py_orders SET qty = qty - 5 WHERE id = ?", [1]),
            Statement("UPDATE py_orders SET qty = qty + 5 WHERE id = ?", [2]),
        ])
        self.assertGreater(txb.commit_lsn, 0)
        chk = db.query("SELECT qty FROM py_orders WHERE id IN (1, 2) ORDER BY id ASC")
        self.assertEqual(chk.rows, [[5], [25]])

        # NDJSON streaming
        stream = db.query_stream("SELECT id, qty FROM py_orders ORDER BY id ASC")
        self.assertEqual(len(stream.columns), 2)
        self.assertEqual(len(list(stream)), 8)

        # Context manager commit & automatic rollback on exception
        with db.transaction(isolation="strict_snapshot") as tx:
            tx.query("UPDATE py_orders SET qty = 888 WHERE id = 3")
        self.assertEqual(db.query("SELECT qty FROM py_orders WHERE id = 3").rows[0][0], 888)

        with self.assertRaises(RuntimeError):
            with db.transaction() as tx:
                tx.query("UPDATE py_orders SET qty = 9999 WHERE id = 4")
                raise RuntimeError("abort tx")
        self.assertEqual(db.query("SELECT qty FROM py_orders WHERE id = 4").rows[0][0], 40)

        # Explicit Idempotency-Key deduplication
        db.query("UPDATE py_orders SET qty = qty + 50 WHERE id = 5", idempotency_key="py-idem-1")
        db.query("UPDATE py_orders SET qty = qty + 50 WHERE id = 5", idempotency_key="py-idem-1")
        self.assertEqual(db.query("SELECT qty FROM py_orders WHERE id = 5").rows[0][0], 100)

        # Structured SimpleDbError
        with self.assertRaises(SimpleDbError) as ctx:
            db.query("SELECT * FROM no_such_table_py")
        self.assertGreaterEqual(ctx.exception.http_status, 400)
        self.assertGreater(ctx.exception.code, 0)

        # Admin diagnostics
        audit = db.admin_diagnostics("audit")
        self.assertIn("events", audit)

    @unittest.skipUnless(os.environ.get("SIMPLEDB_MTLS_URL"), "SIMPLEDB_MTLS_URL not set")
    def test_mtls_client_cert_accepted_and_missing_cert_rejected(self) -> None:
        mtls_url = os.environ["SIMPLEDB_MTLS_URL"]
        ca_file = os.environ["SIMPLEDB_TLS_CA"]
        cert_file = os.environ["SIMPLEDB_TLS_CERT"]
        key_file = os.environ["SIMPLEDB_TLS_KEY"]

        good = SimpleDbClient(
            mtls_url,
            tls_ca_file=ca_file,
            tls_client_cert=cert_file,
            tls_client_key=key_file,
        )
        self.assertEqual(good.health()["status"], "ok")
        res = good.query("SELECT 42 AS answer")
        self.assertEqual(res.rows, [[42]])

        # Without client cert, mTLS server must reject the TLS handshake
        no_cert = SimpleDbClient(mtls_url, tls_ca_file=ca_file)
        with self.assertRaises((urllib.error.URLError, OSError)):
            no_cert.health()

    def test_run_transaction_no_double_commit_on_ambiguous_503(self) -> None:
        commit_calls = 0

        class Handler(http.server.BaseHTTPRequestHandler):
            def log_message(self, format: str, *args: object) -> None:
                pass

            def do_POST(self) -> None:
                nonlocal commit_calls
                length = int(self.headers.get("Content-Length", "0"))
                if length:
                    self.rfile.read(length)
                if self.path == "/v1/tx/begin":
                    body = b'{"tx_id":"tx-py","read_lsn":1,"expires_in_secs":30,"node_role":"primary"}'
                    code = 200
                elif self.path == "/v1/query":
                    body = b'{"columns":[],"rows":[],"rows_affected":1,"lsn":2,"node_role":"primary","execution_ms":0.1}'
                    code = 200
                elif self.path == "/v1/tx/commit":
                    commit_calls += 1
                    body = b'{"error":{"code":1205,"sql_state":"HY000","message":"ambiguous","retryable":true}}'
                    code = 503
                else:
                    body = b'{"rolled_back":true}'
                    code = 200
                self.send_response(code)
                self.send_header("Content-Type", "application/json")
                self.send_header("Content-Length", str(len(body)))
                self.end_headers()
                self.wfile.write(body)

        srv = http.server.HTTPServer(("127.0.0.1", 0), Handler)
        port = srv.server_address[1]
        t = threading.Thread(target=srv.serve_forever, daemon=True)
        t.start()
        try:
            cli = SimpleDbClient(
                f"http://127.0.0.1:{port}",
                retry=RetryPolicy(max_retries=2, base_backoff_secs=0.005, max_backoff_secs=0.02),
            )
            fn_calls = 0

            def work(tx):
                nonlocal fn_calls
                fn_calls += 1
                tx.query("INSERT INTO x VALUES (1)")

            with self.assertRaises(SimpleDbError):
                cli.run_transaction(work)
            self.assertEqual(fn_calls, 1, "run_transaction must NOT re-run closure on ambiguous 503 commit")
            self.assertEqual(commit_calls, 3, "commit must retry with same Idempotency-Key")
        finally:
            srv.shutdown()
            srv.server_close()


if __name__ == "__main__":
    unittest.main()
