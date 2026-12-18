"""Native rolling restarts. All processes and the S3 root belong to this test."""
import argparse
import concurrent.futures
import contextlib
import json
import os
import signal
import subprocess
import time
import uuid

from native_cluster import Cluster
from native_scale import Ledger, leader, manage, phase, revision, status, submit, verify, wait_for


def target(info):
    return ["--target", info["node"], "--store-id", info["store_id"],
            "--instance", info["instance"], "--format", info["native_format"]]


def reject(c, report, info):
    manage(c, "maintain", "--job-id", uuid.uuid4(), "--revision", revision(report),
           *target(info), fail=True)


def check_ready(c, node, status_code):
    with contextlib.closing(c.connect(node)) as sql:
        sql.request("GET", "/v1/ready")
        r = sql.getresponse()
        r.read()
        assert r.status == status_code, (node, r.status)


def run(c, missing):
    node = leader(c)
    c.sponsor = next(n for n in c.nodes if n != node)
    other = next(n for n in c.nodes if n not in (node, c.sponsor))
    ledger = Ledger(c)
    before = status(c)
    verify(c, before)
    info = c.status(node)
    fmt = json.loads(subprocess.check_output([c.exe, "cluster", "native-format"]))
    assert fmt["native_format"] == info["native_format"]
    for key, value in [("instance", str(uuid.uuid4())), ("store_id", str(uuid.uuid4())),
                       ("native_format", info["native_format"]+1)]:
        reject(c, before, {**info, key: value})
    with contextlib.closing(c.connect(node)) as tx:
        pending = tx.call("/v1/tx/begin", {})["tx_id"]
        tx.sql("SELECT count(*) FROM online", tx_id=pending)
        job = submit(c, "maintain", *target(info))
        r = wait_for(c, job, until=("Quiescing",))
        time.sleep(.6)
        check_ready(c, node, 503)
        assert phase(status(c, job)["job"]) == "Quiescing"
        manage(c, "permit", "--job-id", job, "--revision", revision(r), fail=True)
        tx.call("/v1/tx/rollback", {"tx_id": pending})
    with concurrent.futures.ThreadPoolExecutor(1) as pool:
        writer = pool.submit(ledger.write)
        try:
            approved = wait_for(c, job, until=("Offline",), timeout=50)
            w = approved["job"]["window"]
            assert not w["after"] and w["before"]["instance"] == info["instance"]
            assert set(w["before"]["barriers"]) == set(before["directory"]["placements"])
            assert not any(s["leader"] == s["peer"] for s in c.status(node)["groups"])
            permit = ("permit", "--job-id", job, "--revision", revision(approved))
            reject(c, approved, c.status(other))
            # The historical M decision is insufficient if another process stalls.
            os.kill(c.nodes[other].pid, signal.SIGSTOP)
            try:
                manage(c, *permit, fail=True)
            finally:
                os.kill(c.nodes[other].pid, signal.SIGCONT)
            deadline = time.monotonic()+25
            while True:
                try:
                    assert manage(c, *permit)["job"] == approved["job"]
                    break
                except RuntimeError:
                    if time.monotonic() > deadline:
                        raise
                    time.sleep(.2)
            c.stop(node)
            if missing:
                root = c.dir / f"node-{node}"
                (root / "data").rename(root / "saved-data")
                c.start(node)
                c.wait()
                check_ready(c, node, 200)
                assert c.status(node)["mount_errors"]
                time.sleep(2.3)
                assert phase(status(c, job)["job"]) == "Offline"
                reject(c, approved, c.status(other))
                manage(c, *permit, fail=True)
                print("SQL Ready with missing D: second maintenance and stale permit rejected")
                c.stop(node, kill=True)
                (root / "data").rename(root / "empty-data")
                (root / "saved-data").rename(root / "data")
            c.start(node)
            c.wait()
            done = wait_for(c, job, until=("Completed",), timeout=50)
            verify(c, done)
            w = done["job"]["window"]
            assert w["after"]["instance"] == c.status(node)["instance"] != info["instance"]
            assert w["before"] == approved["job"]["window"]["before"]
            assert done["directory"]["placements"] == before["directory"]["placements"]
            assert not done["job"]["stop"] and not done["job"]["changes"]
            manage(c, *permit, fail=True)
            reject(c, done, info)
            manage(c, "maintain", "--preview", "--job-id", uuid.uuid4(),
                   "--revision", revision(done), *target(c.status(other)))
        finally:
            ledger.quit.set()
        writer.result()
    ledger.check()
    print("verified rolling restart", node, "barriers", len(w["after"]["barriers"]))


def shutdown(c):
    node = leader(c)
    old = c.status(node)
    proc = c.nodes[node]
    with contextlib.closing(c.connect(node)) as sql:
        sql.sql("CREATE TABLE orderly(k INT PRIMARY KEY)")
        tx = sql.call("/v1/tx/begin", {})["tx_id"]
        sql.sql("INSERT INTO orderly VALUES(19)", tx_id=tx)
        started = time.monotonic()
        proc.terminate()
        while c.status(node)["sql_ready"]:
            assert time.monotonic()-started < 4
            time.sleep(.04)
        check_ready(c, node, 503)
        assert proc.poll() is None
        sql.call("/v1/tx/commit", {"tx_id": tx}, {"Idempotency-Key": "exit-19"})
        assert proc.wait(timeout=10) == 0
        del c.nodes[node]
        print("admission stopped, active transaction committed, exit seconds",
              round(time.monotonic()-started, 3))
    c.start(node)
    c.wait()
    assert c.status(node)["instance"] != old["instance"]
    for i in c.nodes:
        with contextlib.closing(c.connect(i)) as sql:
            assert sql.sql("SELECT * FROM orderly")["rows"] == [[19]]


if __name__ == "__main__":
    parser = argparse.ArgumentParser()
    parser.add_argument("binary")
    parser.add_argument("--mode", choices=("balanced", "strict"), default="balanced")
    parser.add_argument("--groups", type=int, default=3)
    parser.add_argument("--missing", action="store_true")
    parser.add_argument("--sigterm", action="store_true")
    a = parser.parse_args()
    with Cluster(a.binary, mode=a.mode, groups=a.groups) as cluster:
        if a.sigterm:
            shutdown(cluster)
        else:
            run(cluster, a.missing)
