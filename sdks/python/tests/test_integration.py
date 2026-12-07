from __future__ import annotations

import json
import os
import sys
import unittest
import urllib.error

sys.path.insert(0, os.path.abspath(os.path.join(os.path.dirname(__file__), "..")))

from simpledb_sdk import SimpleDbClient, SimpleDbError, Statement


class TestSimpleDbPythonSdk(unittest.TestCase):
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


if __name__ == "__main__":
    unittest.main()
