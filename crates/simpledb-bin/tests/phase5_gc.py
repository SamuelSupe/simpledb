"""Exercise the public history barrier with a real pinned SQL transaction.

Only uses a fresh disposable cluster and prefix. Both modes must keep a
protected reader, wait for a complete cut, and enforce the cutoff on restart.
"""

import argparse
import json
import os
import subprocess
import time
import uuid
from contextlib import closing

from native_cluster import Cluster
from native_restore import command, covered, kill_all, restore, target_for
from phase5_cuts import discard


def collect(c, job, through, apply=False, fail=False):
    cmd = [
        c.exe,
        "cluster",
        "gc-native",
        *c.args(1),
        "--through",
        str(through),
        "--retain-seconds",
        "10",
        "--job-id",
        job,
    ]
    if apply:
        cmd.append("--apply")
    out = subprocess.run(
        cmd,
        capture_output=True,
        check=False,
        text=True,
        timeout=35,
        env={**os.environ, "TOKIO_WORKER_THREADS": "2", "RUST_LOG": "error"},
    )
    if fail:
        assert out.returncode != 0, (out.stdout, out.stderr)
        return out.stderr
    assert not out.returncode, (out.stdout, out.stderr)
    return json.loads(out.stdout)


def eventually(condition, timeout=35):
    end = time.monotonic() + timeout
    while time.monotonic() < end:
        if value := condition():
            return value
        time.sleep(0.25)
    raise TimeoutError("GC frontier did not advance")


def advance(c):
    # Every ingress must explicitly advance its own lower bound. An idle,
    # partitioned or blocked host must never be evicted merely by age.
    for i in c.nodes:
        with closing(c.connect(i)) as client:
            assert client.sql("SELECT v FROM t WHERE k=1")["rows"] == [[2]]


def verify(c, job, through, final):
    report = collect(c, job, through, apply=True)
    assert report["witnesses"] == len(c.cfg["streams"]) and report["completed"] == final, report
    verify_reads(c, through)


def verify_reads(c, through):
    for i in c.nodes:
        with closing(c.connect(i)) as client:
            assert client.sql("SELECT v FROM t WHERE k=1")["rows"] == [[2]]
            client.request(
                "POST",
                "/v1/query",
                json.dumps({"sql": "SELECT v FROM t WHERE k=1", "as_of_lsn": through}),
                {"Content-Type": "application/json"},
            )
            response = client.getresponse()
            result = json.loads(response.read())
            assert response.status == 400 and result["error"]["code"] == 1054, (response.status, result)
            assert "GC watermark" in result["error"]["message"], result
            assert client.sql("SELECT k,v FROM t ORDER BY k", as_of_lsn=through + 1)["rows"] == [
                [1, 2],
                [11, 2],
                [21, 2],
            ]
            assert client.sql("SELECT v FROM t WHERE k=1")["rows"] == [[2]]

    def reached():
        snapshots = [c.status(i) for i in c.nodes]
        return all(
            s and len(s["streams"]) == 3 and all(f["gc"] == through for f in s["streams"].values())
            for s in snapshots
        )

    eventually(reached)


def exercise(c):
    job = str(uuid.uuid4())
    with c, closing(c.connect(1)) as a, closing(c.connect(2)) as b:
        a.sql(
            "CREATE TABLE t (k INT PRIMARY KEY,v INT) PARTITION BY RANGE(k) "
            "(PARTITION a VALUES LESS THAN (10), PARTITION b VALUES LESS THAN (20), "
            "PARTITION c VALUES LESS THAN (40))"
        )
        a.sql("INSERT INTO t VALUES(1,1),(11,1),(21,1)")
        tx = a.call("/v1/tx/begin", {"read_only": True})
        assert a.sql("SELECT v FROM t WHERE k=1", tx_id=tx["tx_id"])["rows"] == [[1]]
        through = b.sql("UPDATE t SET v=2", "overwrite")["lsn"]
        assert through > tx["read_lsn"]
        assert a.sql("SELECT v FROM t WHERE k=1", tx_id=tx["tx_id"])["rows"] == [[1]]
        assert b.sql("SELECT v FROM t WHERE k=1", as_of_lsn=through)["rows"] == [[2]]
        # An independent DDL forces a full cut even with Strict delta publication.
        b.sql("CREATE TABLE after_gc (k INT PRIMARY KEY)")
        advance(c)

        def pinned():
            # GC uses the minimum of the wall and the committed TSO window.
            # A completely idle deployment has no need to advance that window.
            assert b.sql("SELECT v FROM t WHERE k=1")["rows"] == [[2]]
            p = collect(c, job, through)
            s = p["limits"]
            if s["now"] - (10_000 << 18) > through and s["backup_safe_ts"] > through:
                assert s["oldest_reader"] <= tx["read_lsn"] and not p["eligible"], p
                return p

        before = eventually(pinned)
        print("held reader", before, flush=True)
        assert "history retained" in collect(c, job, through, True, True)
        a.call("/v1/tx/rollback", {"tx_id": tx["tx_id"]})

        def eligible():
            advance(c)
            result = collect(c, job, through)
            return result if result["eligible"] else None

        preview = eventually(eligible)
        assert preview["limits"]["current"] < through and preview["completed"] is None
        report = collect(c, job, through, True)
        final = report["completed"]
        assert final and report["witnesses"] == 3, report
        assert "fenced" in collect(c, job, through + 1, True, True).lower()
        verify(c, job, through, final)
        print("advanced", report, flush=True)
    mode = c.cfg["dr"]["mode"]
    root = c.cfg["dr"]["root"]
    with c:
        verify(c, job, through, final)
        print("cold GC verification passed", mode, flush=True)
        # Force a business update after GC, then wait until the exact D
        # prefix has been archived. Balanced does not wait for S3 at ACK.
        with closing(c.connect(2)) as client:
            inserted = client.sql("INSERT INTO after_gc VALUES (3)")["lsn"]
        eventually(lambda: covered(c, inserted, single_stream=True))
        kill_all(c)
    target = target_for(c)
    discard(c)
    plan = command(c.exe, "inspect-archive", "--source", root)
    target, _ = restore(target, root, plan, str(uuid.uuid4()))
    with target:
        verify_reads(target, through)
        with closing(target.connect(3)) as client:
            assert client.sql("SELECT * FROM after_gc")["rows"] == [[3]]
        # GC boundaries survive a generation change. Source jobs and
        # process-local reader registrations cannot be reused in the target.
        seen = collect(target, job, through)
        assert seen["limits"]["current"] == through and not seen["eligible"] and seen["completed"] is None
    print("S3-only GC verification passed", mode, flush=True)


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("exe")
    parser.add_argument("--mode", required=True, choices=("balanced", "strict"))
    args = parser.parse_args()
    exercise(Cluster(args.exe, mode=args.mode))
