import os
import unittest
from concurrent.futures import ThreadPoolExecutor

from simpledb_sdk import GenerationMismatch, SimpleDbClient

HIGH = 471234935382867969
URL = os.getenv("SIMPLEDB_TEST_NATIVE_URL")


@unittest.skipUnless(URL, "run via sdks/native_contract.py")
class NativeClientTest(unittest.TestCase):
    def test_generation_is_shared_across_sessions(self):
        old = SimpleDbClient.native(URL)
        first = old.cluster_identity
        old.query("SELECT 1")
        old.query("SELECT check_floor")
        stream = iter(old.query_stream("SELECT 1"))
        self.assertEqual(next(stream), [1])
        tx = old.begin_tx()
        with ThreadPoolExecutor(1) as executor:
            delayed = executor.submit(old.query, "SELECT delayed")
            old.query("SELECT barrier")
            with self.assertRaises(GenerationMismatch) as mismatch:
                tx.commit()
            key = mismatch.exception.idempotency_key
            self.assertTrue(key)
            self.assertEqual(mismatch.exception.identity, first)
            tx.rollback()
            with self.assertRaises(GenerationMismatch):
                next(stream)
            for client in [old, old.new_session(), old.for_tenant("new")]:
                with self.assertRaises(GenerationMismatch):
                    client.query("SELECT forbidden")
            fresh = SimpleDbClient.native(URL)
            with self.assertRaises(GenerationMismatch):
                delayed.result(3)
        receipt = fresh.lookup_receipt(first, "tx_commit", key, "a"*64)
        self.assertEqual(receipt["source_lsn"], HIGH)
        self.assertEqual(fresh.last_lsn, 0)
        fresh.query("SELECT fresh")
        self.assertEqual(fresh.last_lsn, 7)
        self.assertEqual(old.last_lsn, HIGH)
