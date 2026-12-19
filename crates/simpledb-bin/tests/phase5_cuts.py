"""Destroy disposable clusters at specific S3 publication boundaries.

The forwarding fixture is restricted to local MinIO. It preserves the original
S3 request and conditional write headers, never logs keys, and never fabricates
a success. Held requests are discarded after all source processes are dead.
"""

import argparse
import hashlib
import http.client
import json
import os
import shutil
import threading
import time
import uuid
from concurrent.futures import ThreadPoolExecutor
from contextlib import closing, contextmanager
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path
from urllib.parse import urlsplit

from native_cluster import Cluster
from native_restore import command, covered, digest, kill_all, restore, target_for
from native_strict import request, wait_until

CASES = ("bootstrap", "range", "manifest", "prepared", "published", "ack")


class Boundary:
    def __init__(self, target):
        self.target = target
        self.lock = threading.Lock()
        self.hit = threading.Event()
        self.done = threading.Event()
        self.stage = None
        self.sent = set()
        self.referenced = None
        self.bad = None
        self.injected = 0
        self.complete = lambda: True

    def arm(self, stage):
        with self.lock:
            self.stage = stage
            self.sent.clear()

    def intercept(self, method, path, data, after=False):
        if method != "PUT":
            return False
        with self.lock:
            stage = self.stage
            if stage is None:
                return False
            if "/backup/" in path:
                key = hashlib.sha256(data).digest()
                assert path.endswith(key.hex())
                if after:
                    self.sent.add(key)
                if stage == "range" and not after:
                    self.hit.set()
                    return True
            if path.endswith("/HEAD"):
                # A clock-reservation CAS must not count as a published
                # manifest. Require the hash of a newly uploaded blob.
                tip = next((k for k in self.sent if k in data), None)
                if tip and (
                    stage in ("published", "prepared")
                    and after
                    and self.complete()
                    or stage in ("bootstrap", "manifest")
                    and not after
                ):
                    self.referenced = tip.hex()
                    self.hit.set()
                    return True
            return False


class Relay(BaseHTTPRequestHandler):
    protocol_version = "HTTP/1.1"

    def log_message(self, *args):
        pass

    def forward(self):
        gate = self.server.gate
        path = urlsplit(self.path).path
        data = self.rfile.read(int(self.headers.get("Content-Length", "0")))
        self.close_connection = True
        if gate.intercept(self.command, path, data):
            gate.done.wait(50)
            return
        try:
            with closing(http.client.HTTPConnection(*gate.target, timeout=20)) as upstream:
                upstream.request(self.command, self.path, data, dict(self.headers))
                r = upstream.getresponse()
                payload = r.read()
                if 200 <= r.status < 300 and gate.intercept(self.command, path, data, after=True):
                    gate.done.wait(50)
                    return
                if gate.bad and self.command == "GET" and path.endswith("/" + gate.bad) and payload:
                    gate.injected += 1
                    payload = bytes([payload[0] ^ 1]) + payload[1:]
                self.send_response_only(r.status)
                for header, value in r.getheaders():
                    if header.lower() not in ("connection", "transfer-encoding", "content-length"):
                        self.send_header(header, value)
                self.send_header("Content-Length", r.getheader("Content-Length", str(len(payload))))
                self.send_header("Connection", "close")
                self.end_headers()
                self.wfile.write(payload)
        except (ConnectionError, BrokenPipeError):
            return

    do_GET = do_POST = do_HEAD = do_PUT = do_DELETE = forward


@contextmanager
def instrument():
    orig = os.environ["AWS_ENDPOINT_URL"]
    target = urlsplit(orig)
    pid = int(os.environ["SIMPLEDB_DISPOSABLE_MINIO_PID"])
    if (
        target.scheme != "http"
        or target.hostname != "127.0.0.1"
        or not target.port
        or pid <= 1
        or Path(f"/proc/{pid}/exe").resolve(strict=True).name != "minio"
    ):
        raise RuntimeError("requires a private local MinIO test service")
    with ThreadingHTTPServer(("127.0.0.1", 0), Relay) as server:
        server.gate = Boundary((target.hostname, target.port))
        task = threading.Thread(target=server.serve_forever, daemon=True)
        task.start()
        try:
            os.environ["AWS_ENDPOINT_URL"] = "http://127.0.0.1:" + str(server.server_port)
            yield server.gate
        finally:
            os.environ["AWS_ENDPOINT_URL"] = orig
            server.gate.done.set()
            server.shutdown()
            task.join()


def discard(c):
    if c.nodes:
        raise AssertionError("source processes still alive")
    for i in range(1, 4):
        shutil.rmtree(c.dir / f"node-{i}")
    c.key.unlink()
    c.file.unlink()


def bootstrap(c, gate):
    gate.arm("bootstrap")
    try:
        for i in (1, 2, 3):
            c.start(i)
        assert gate.hit.wait(30) and gate.referenced, c.dir
        states = [c.status(i) for i in c.nodes]
        assert all(s and not s["sql_ready"] for s in states), states
    finally:
        kill_all(c)
    discard(c)
    gate.done.set()
    command(c.exe, "inspect-archive", "--source", c.cfg["dr"]["root"], fail=True)
    print("no SQL or recoverable root before first baseline CAS", flush=True)


def run(exe, mode, case):
    if case == "prepared" and mode != "strict":
        return
    os.environ["SIMPLEDB_NATIVE_BASELINE"] = "2pc,strict" if case == "prepared" else "2pc"
    c = Cluster(exe, mode=mode)
    root = c.cfg["dr"]["root"]
    insert = "INSERT INTO t VALUES(1,10),(11,20),(21,30)"
    update = "UPDATE t SET v=v+1"
    select = "SELECT k,v FROM t ORDER BY k"
    with instrument() as gate:
        if case == "bootstrap":
            return bootstrap(c, gate)
        with c, closing(c.connect()) as client, ThreadPoolExecutor(1) as pool:
            client.sql(
                "CREATE TABLE t(k INT PRIMARY KEY,v INT) PARTITION BY RANGE(k) "
                "(PARTITION a VALUES LESS THAN (10), PARTITION b VALUES LESS THAN (20),"
                "PARTITION c VALUES LESS THAN (40))"
            )
            initial = client.sql(insert, "seed")
            wait_until(lambda: covered(c, initial["lsn"]), 30)
            prior = command(exe, "inspect-archive", "--source", root)
            # Strict can publish a prepare-only prefix. Distinguish that
            # genuine root from the later one with a completed decision.
            if case == "published" and mode == "strict":

                def complete():
                    p = command(exe, "inspect-archive", "--source", root)
                    return p["transactions"] == prior["transactions"] + 1 and not p["unresolved_prepares"]

                gate.complete = complete
            gate.arm(case)
            tail = pool.submit(request, c, 2, "/v1/query", {"sql": update}, {"Idempotency-Key": "tail"})
            if mode == "balanced" or case == "ack":
                assert tail.result(25)[0] == 200, tail.result()
            if case != "ack":
                assert gate.hit.wait(25), (case, c.dir)
                if mode == "strict":
                    assert not tail.done(), tail.result()
            t = time.monotonic()
            kill_all(c)
            gate.done.set()
            ok = not tail.exception(10) and tail.result()[0] == 200
            if case != "ack" and mode == "strict":
                assert not ok
            ack = tail.result()[1]["lsn"] if ok else None
        target = target_for(c)
        discard(c)
        plan = command(exe, "inspect-archive", "--source", root)
        kept = plan["transactions"] == prior["transactions"] + 1
        assert plan["transactions"] == prior["transactions"] + int(kept), plan
        for g, lsn in plan["source"]["lsns"].items():
            assert lsn == prior["source"]["lsns"][g] + int(kept and g != "1"), plan
        if case in ("published", "prepared"):
            assert plan["manifest"] == gate.referenced and kept == (case == "published"), plan
            assert bool(plan["unresolved_prepares"]) == (case == "prepared"), plan
        elif case in ("manifest", "range"):
            assert not kept and plan["manifest"] == prior["manifest"] != gate.referenced, plan
        if mode == "strict" and ok:
            assert kept
        if case == "published":
            # Present the exact same root with a corrupted referenced blob.
            # Recovery must fail closed, never select an older archive.
            gate.bad = plan["manifest"]
            command(exe, "inspect-archive", "--source", root, fail=True)
            assert gate.injected
            gate.bad = None
    target, _ = restore(target, root, plan, str(uuid.uuid4()))
    with target, closing(target.connect(3)) as client:
        got = client.sql(select)["rows"]
        expected = [[1, 10], [11, 20], [21, 30]]
        assert got == [[k, v + int(kept)] for k, v in expected], (got, plan)
        assert client.sql(select, as_of_lsn=initial["lsn"])["rows"] == expected
        for key, sql, found, lsn in (("seed", insert, True, initial["lsn"]), ("tail", update, kept, ack)):
            reply = client.call(
                "/v1/recovery/lookup",
                {"source": c.identity, "scope": "query", "key": key, "digest": digest(sql)},
            )
            assert (reply["state"] == "found") == found, reply
            if found and lsn:
                assert reply["source_lsn"] == lsn
        duration = time.monotonic() - t
    print(
        json.dumps(
            {
                "mode": mode,
                "stage": case,
                "sequence": plan["source"]["sequence"],
                "tail_ack": ok,
                "tail_visible": kept,
                "confirmed_lost": int(ok and not kept),
                "unknown": int(not ok),
                "prepares": plan["unresolved_prepares"],
                "corrupt_rejected": bool(gate.injected),
                "verified_seconds": round(duration, 3),
            }
        ),
        flush=True,
    )


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("exe")
    parser.add_argument("--mode", choices=["strict", "balanced"], required=True)
    parser.add_argument("--cases", nargs="+", choices=CASES, default=CASES)
    args = parser.parse_args()
    for stage in args.cases:
        run(args.exe, args.mode, stage)
