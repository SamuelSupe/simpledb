"""Strict end-to-end test. Use only with an exclusively owned disposable MinIO."""
from concurrent.futures import ThreadPoolExecutor
from contextlib import closing, contextmanager
import hashlib
import json
import os
from pathlib import Path
import signal
import subprocess
import sys
import time
import tempfile
import http.client

from native_cluster import Cluster


@contextmanager
def pause_s3():
    pid = int(os.environ["SIMPLEDB_DISPOSABLE_MINIO_PID"])
    assert pid > 1 and Path(f"/proc/{pid}/exe").resolve(strict=True).name == "minio"
    os.kill(pid, signal.SIGSTOP)
    try:
        yield
    finally:
        os.kill(pid, signal.SIGCONT)


def wait_until(check, seconds=10):
    end = time.monotonic() + seconds
    while time.monotonic() < end:
        if result := check():
            return result
        time.sleep(.04)
    raise TimeoutError("Strict condition did not converge")


def request(cluster, node, path, data, headers=None):
    with closing(cluster.connect(node)) as conn:
        conn.request("POST", path, json.dumps(data), {"Content-Type": "application/json", **(headers or {})})
        resp = conn.getresponse()
        raw = resp.read()
        if path == "/v1/query/stream" and resp.status == 200:
            return resp.status, list(map(json.loads, raw.splitlines()))
        return resp.status, json.loads(raw)


def verify(cluster):
    out = subprocess.check_output([cluster.exe, "cluster", "verify-native-base", "--file", cluster.file],
                                  timeout=60, env={**os.environ, "RUST_LOG": "error"})
    return json.loads(out)


def private_after(cluster, node, prior):
    # The HTTP acknowledgement need not wait for every follower to apply
    # Protect. An older private prefix must never satisfy this observation.
    report = cluster.status(node)
    if not report or set(report["streams"]) != {"2", "3", "4"}:
        return False
    streams = report["streams"].values()
    return all(g["visible_ts"] >= prior and g["lsn"] > g["visible_lsn"] == g["protected_lsn"]
               for g in streams) and len({g["timestamp"] for g in streams}) == 1


def test_strict(exe):
    with Cluster(exe, mode="strict") as c, ThreadPoolExecutor(10) as pool:
        with closing(c.connect()) as client:
            client.sql("CREATE TABLE t(k INT PRIMARY KEY, v INT) PARTITION BY RANGE(k) "
                       "(PARTITION a VALUES LESS THAN (10), PARTITION b VALUES LESS THAN (20),"
                       "PARTITION c VALUES LESS THAN (40))")
            seed = client.sql("INSERT INTO t VALUES(1,10),(11,20),(21,30)", "seed")
        before = verify(c)
        select = "SELECT k,v FROM t ORDER BY k"
        update = "UPDATE t SET v=v+1"
        change = {"sql": update}
        key = {"Idempotency-Key": "once"}
        digest = hashlib.sha256(json.dumps([update, [], "default", False], separators=(",", ":")).encode()).hexdigest()
        receipt = {"source": c.identity, "scope": "query", "key": "once", "digest": digest}
        with pause_s3():
            commit = pool.submit(request, c, 1, "/v1/query", change, key)

            wait_until(lambda: private_after(c, 2, seed["lsn"]))
            reads = [pool.submit(request, c, i, "/v1/query", {"sql": select}) for i in (1, 2, 3)]
            stream = pool.submit(request, c, 2, "/v1/query/stream", {"sql": select})
            lookup = pool.submit(request, c, 3, "/v1/recovery/lookup", receipt)
            retry = pool.submit(request, c, 2, "/v1/query", change, key)
            old = request(c, 2, "/v1/query", {"sql": select, "as_of_lsn": seed["lsn"]})
            assert old[0] == 200 and old[1]["rows"] == [[1,10],[11,20],[21,30]], old
            time.sleep(.25)
            for future in [commit, *reads, stream, lookup, retry]:
                assert not future.done(), future.result()
            print("S3 paused, internal apply on all three groups, only historical read completed", flush=True)

        status, written = commit.result(25)
        assert status == 200 and written["rows_affected"] == 3, (status, written)
        for future in reads:
            status, rows = future.result(20)
            assert status == 200 and rows["rows"] == [[1,11],[11,21],[21,31]], (status, rows)
        status, data = stream.result(20)
        assert status == 200 and data[1:] == [[1,11],[11,21],[21,31]], data
        status, found = lookup.result(20)
        assert status == 200 and found["source_lsn"] == written["lsn"], (status, found)
        status, repeated = retry.result(20)
        assert status == 200 and repeated["lsn"] == written["lsn"], (status, repeated)
        after = verify(c)
        assert after["sequence"] > before["sequence"] and after["round"] == before["round"]
        assert after["safe_ts"] == before["safe_ts"]
        print("Strict same-round publication, stream, strong reads, replay and retry passed", after, flush=True)

        old_schema = max(g["schema"] for g in c.status(3)["streams"].values())
        with pause_s3():
            ddl = pool.submit(request, c, 1, "/v1/query", {"sql":"CREATE TABLE private_ddl(x INT PRIMARY KEY)"})
            # D has applied all schema fences. M can start a seal only after
            # verifying the previous HEAD, which is inaccessible while paused.
            wait_until(lambda: (r := c.status(3)) and all(
                g["schema"] > old_schema for g in r["streams"].values()))
            status, rows = request(c, 2, "/v1/query", {"sql":"SHOW TABLES"})
            assert status != 200 or "private_ddl" not in str(rows), (status, rows)
            assert not ddl.done(), ddl.result()
        status, data = ddl.result(25)
        assert status == 200, data
        assert "private_ddl" in str(request(c, 3, "/v1/query", {"sql":"SHOW TABLES"}))
        final = verify(c)
        assert final["round"] > after["round"]
        print("Strict catalog unpublished until D witnesses and M decision covered", final, flush=True)

        with pause_s3():
            delayed = pool.submit(request, c, 1, "/v1/query", change, {"Idempotency-Key":"timeout"})
            wait_until(lambda: private_after(c, 2, written["lsn"]))
            status, data = delayed.result(20)
            assert status >= 400 and data["error"]["code"] == 1180, (status, data)
            wait_until(lambda: private_after(c, 2, written["lsn"]))
        with closing(c.connect(3)) as client:
            replayed = client.sql(update, "timeout")
            assert replayed["rows_affected"] == 3
            assert client.sql(select)["rows"] == [[1,12],[11,22],[21,32]]
        print("Strict timeout remained unknown, original key reconciled exactly once", flush=True)


        # Disconnect the original SQL coordinator and the active Meta publisher.
        victim = next(g["leader"] for g in c.status(1)["groups"] if g["group"] == 1)
        live = next(i for i in c.nodes if i != victim)
        sequence = verify(c)["sequence"]
        active = wait_until(lambda: (r := c.status(live)) and (root := r["recovery"]["active"]) and
                            root["sequence"] >= sequence and root)
        with pause_s3():
            lost = pool.submit(request, c, victim, "/v1/query", change, {"Idempotency-Key":"lost"})
            wait_until(lambda: private_after(c, live, replayed["lsn"]))
            c.stop(victim, kill=True)
            try:
                raise AssertionError(lost.result(5))
            except (OSError, http.client.RemoteDisconnected):
                pass
            wait_until(lambda: (r := c.status(live)) and all(g["leader"] in c.nodes for g in r["groups"]))
            assert c.status(live)["recovery"]["active"] == active
            retry = pool.submit(request, c, live, "/v1/query", change, {"Idempotency-Key":"lost"})
            time.sleep(.25)
            assert not retry.done(), retry.result()
        status, data = retry.result(20)
        assert status == 200 and data["rows_affected"] == 3, (status, data)
        c.start(victim)
        c.wait()
        with closing(c.connect(victim)) as client:
            assert client.sql(update,"lost")["lsn"] == data["lsn"]
            assert client.sql(select)["rows"] == [[1,13],[11,23],[21,33]]
        print("Strict publisher died before S3 recovery, switched leaders and checked all rows", flush=True)


def test_admin(exe):
    with tempfile.NamedTemporaryFile(mode="w") as auth, ThreadPoolExecutor(2) as pool:
        secret = os.urandom(32).hex()
        json.dump({"auth_enabled":True,"admin_token":secret},auth)
        auth.flush()
        with Cluster(exe, mode="strict", auth=auth.name) as c:
            headers = {"Authorization":"Bearer " + secret}
            def list_tenants():
                with closing(c.connect(2)) as client:
                    client.request("GET","/v1/admin/tenants",headers=headers)
                    response = client.getresponse()
                    return response.status, json.loads(response.read())

            prior = max(g["schema"] for g in c.status(2)["streams"].values())
            with pause_s3():
                create = pool.submit(request,c,1,"/v1/admin/tenants",{"slug":"pending"},headers)
                wait_until(lambda: (r := c.status(2)) and any(
                    g["schema"] > prior or g["debt"] > 0 for g in r["streams"].values()))
                listing = pool.submit(list_tenants)
                time.sleep(.2)
                if listing.done():
                    status, tenants = listing.result()
                    assert status != 200 or "pending" not in str(tenants)
                assert not create.done()
            assert create.result(20)[0] == 201
            assert "pending" in str(list_tenants()[1])
            print("Strict admin create and metadata visibility passed", flush=True)


if __name__ == "__main__":
    test_strict(sys.argv[1])
    test_admin(sys.argv[1])
