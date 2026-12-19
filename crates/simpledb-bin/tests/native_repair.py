"""Fresh, disposable native clusters only. Never touches a pre-existing data directory."""
import argparse
import contextlib
import http.client
import json
import os
import signal
import time

from native_cluster import Cluster
from native_scale import add, phase, revision, status, verify


def wait(c, test, why, timeout=55):
    start = time.monotonic()
    last = None
    while time.monotonic() < start+timeout:
        for i, p in c.nodes.items():
            if p.poll() is not None:
                raise RuntimeError((i, p.returncode, c.dir))
        try:
            r = status(c)
        except RuntimeError:
            time.sleep(.15)
            continue
        fleet = r["directory"]["fleet"]
        now = (revision(r), fleet["repairs"], phase(r["job"]) if r["job"] else None)
        if now != last:
            print(why, now, r["blocked"], flush=True)
            last = now
        if test(r):
            return r
        time.sleep(.025 if why == "interrupt new peer" else .095)
    raise TimeoutError((why, r["health"], r["blocked"], c.dir))


def sql(c, node, statement, key=None, **kw):
    end = time.monotonic()+35
    while True:
        try:
            with contextlib.closing(c.connect(node)) as conn:
                return conn.sql(statement, key, **kw)
        except (OSError, http.client.HTTPException, AssertionError):
            if time.monotonic() > end:
                raise
            time.sleep(.15)


def lost_quorum(c, old, group):
    # Inject the second outage before the learner can be promoted. Only the
    # requested group uses host 3, so the other consensus groups retain two votes.
    def adding(r):
        j = r["job"]
        return j and j["changes"][0]["group"] == group and phase(j) in ("Adding", "Catching")

    paused = wait(c, adding, "interrupt repairing group")
    assert not paused["directory"]["fleet"]["repairs"]
    voters = old["directory"]["placements"][str(group)]["peers"]
    assert sorted(voters.values()) == [1, 2, 3]

    def unpromoted():
        local = c.status(1)
        peer = next(g for g in local["groups"] if g["group"] == group)
        assert sorted(peer["voters"]) == sorted(map(int, voters)) and not peer["outgoing"], peer
        assert set(c.nodes).intersection(voters.values()) == {1}
        if group != 1:
            state = wait(c, lambda r: True, "verify surviving Meta majority", timeout=15)
            assert state["directory"]["placements"][str(group)]["peers"] == voters
            assert not state["directory"]["fleet"]["repairs"]
        return peer["applied"]

    def denied(stmt, key=None):
        with contextlib.closing(c.connect(1)) as conn:
            conn.sock.settimeout(4)
            try:
                result = conn.sql(stmt, key)
            except TimeoutError:
                return "timeout"
            except AssertionError as exc:
                _, _, status_code, body = exc.args[0]
                assert status_code in (500, 503, 504), exc
                code = json.loads(body)["error"]["code"]
                assert code in (1180, 1205), exc
                return code
            raise AssertionError(("served without majority", group, stmt, result))

    c.stop(2, kill=True)
    try:
        time.sleep(2.5)
        at = unpromoted()
        write = denied("INSERT INTO ledger VALUES (4, 100)", "no-quorum")
        read = denied("SELECT v FROM ledger WHERE k=1")
        assert unpromoted() == at
        print("no majority", group, "no promotion, write ACK or strong read", write, read, flush=True)
    finally:
        c.start(2)


def permanent(c, scenario):
    old = status(c)
    assert not old["directory"]["fleet"]["repairs"]
    victim = 3
    m = old["directory"]["placements"]["1"]
    quorum = scenario in ("quorum", "meta-quorum")
    ddl = "CREATE TABLE ledger (k INT PRIMARY KEY, v INT)"
    if quorum:
        # An unpartitioned table is routed by table ID and may still have
        # quorum when ls-0 is down. All test rows must hit the first range.
        ddl += (" PARTITION BY RANGE(k) (PARTITION a VALUES LESS THAN (10),"
                " PARTITION b VALUES LESS THAN (20), PARTITION c VALUES LESS THAN (30))")
    sql(c, 1, ddl)
    if quorum:
        parts = sql(c, 1, "SHOW PARTITIONS FROM ledger")["rows"]
        assert next(p for p in parts if int(p[0]) == 0)[2:4] == ["ls-0", "Active"], parts
        assert old["directory"]["placements"]["2"]["group"]["name"] == "ls-0"
    first = sql(c, 1, "INSERT INTO ledger VALUES (1, 50)", "before")
    assert sql(c, 3, "SELECT * FROM ledger", min_lsn=first["lsn"])["rows"] == [[1,50]]
    c.stop(victim, kill=True)
    time.sleep(.55)
    c.start(victim)
    c.wait()
    wait(c, lambda r: not r["health"]["degraded"] and r["health"]["sampled_ms"], "transient")
    time.sleep(1.2)
    verify(c, old)
    assert revision(status(c)) == revision(old)
    print("short outage preserved all voters")
    c.stop(victim, kill=True)
    root = c.dir / "node-3"
    if scenario in ("disk","meta"):
        (root / ("data" if scenario == "disk" else "meta")).rename(root / "failed")
        c.start(victim)
    else:
        # Keep the original volume offline. A blank volume may not resume it.
        root.rename(c.dir / "lost")
        root.mkdir()
        c.start(victim)
        assert c.nodes[victim].wait(timeout=10) != 0
        c.nodes.pop(victim)
        root.rmdir()
    degraded = wait(c, lambda r: any(v["node"] == victim for v in r["health"]["degraded"]),
                    "failure observed")
    first_issue = degraded["health"]["degraded"][0]
    assert first_issue["cause"] == ("FailedReplica" if scenario in ("disk","meta") else "Offline")
    expected = [g for g,p in old["directory"]["placements"].items() if victim in p["peers"].values()]
    if scenario == "disk":
        expected.remove("1")
    if scenario == "meta":
        expected = ["1"]
    if scenario in ("zone", "spare"):
        blocked = wait(c, lambda r: any("no healthy target" in v["blocked"] for v in r["health"]["degraded"]),
                       "no eligible target")
        assert revision(blocked) == revision(old)
        print("blocked", blocked["health"]["degraded"][0])
        mid = sql(c, 2, "INSERT INTO ledger VALUES (2, 70)", "reduced")
        assert sql(c, 1, "SELECT count(*) FROM ledger", min_lsn=mid["lsn"])["rows"] == [[2]]
        registered = add(c, len(c.cfg["nodes"])+1, zone="az-2")
        assert not registered["job"]["changes"]
    elif scenario == "storage":
        pid = int(os.environ["SIMPLEDB_DISPOSABLE_MINIO_PID"])
        assert pid > 1
        os.kill(pid, signal.SIGSTOP)
        try:
            blocked = wait(c, lambda r: any("object store pending" in v["blocked"] for v in r["health"]["degraded"]),
                           "no replacement on store failure", timeout=30)
            assert revision(blocked) == revision(old)
        finally:
            os.kill(pid, signal.SIGCONT)
    if scenario in ("retarget","reverify"):
        early = scenario == "retarget"
        interrupt = ("Adding","Catching") if early else ("Joint","Verifying")
        interrupted = wait(c, lambda r: r["job"] and phase(r["job"]) in interrupt, "interrupt new peer")
        j = interrupted["job"]
        failed = j["changes"][0]
        assert failed["group"] == 1 and failed["target"] > 3
        c.stop(failed["target"], kill=True)
        original = j["request"]["job"]
        wait(c, lambda r: not r["job"] or r["job"]["request"]["job"] != original,
             "record secondary failure")
        ended = status(c, original)["job"]
        assert phase(ended) == ("Cancelled" if early else "Degraded"), ended
        assert not ended["stop"] and not ended["reserved"]
        assert bool(ended["completed"]) == (not early)
        print("secondary failure handled", phase(ended), failed["to"])
    if scenario == "return":
        # Reappear while M is moving but the D groups have not been touched.
        first_job = wait(c, lambda r: r["job"] and r["job"]["changes"][0]["group"] == 1,
                         "return during M repair")
        (c.dir / "lost").rename(root)
        c.start(victim)
        c.wait()
        assert first_job["directory"]["fleet"]["repairs"] == 0
        expected = ["1"]
    if quorum:
        lost_quorum(c, old, 1 if scenario == "meta-quorum" else 2)
    result = wait(c, lambda r: r["directory"]["fleet"]["repairs"] == len(expected)
                  and r["job"] is None, "completed", timeout=100 if scenario == "default" else 55)
    if scenario in ("retarget","reverify"):
        assert [1,failed["to"]] in result["directory"]["fleet"]["invalid_peers"]
        assert all(failed["target"] not in p["peers"].values() for p in result["directory"]["placements"].values())
        c.start(failed["target"])
    for g, p in result["directory"]["placements"].items():
        if g in expected:
            assert victim not in p["peers"].values()
            assert [int(g),victim] in result["directory"]["fleet"]["invalid_peers"]
        else:
            assert p == old["directory"]["placements"][g]
    last = status(c, result["directory"]["fleet"]["last_repair"])["job"]
    evidence = last["request"]["intent"]["Repair"]
    assert evidence["observations"] >= 3 and evidence["elapsed_ms"] >= (60000 if scenario == "default" else 4000)
    assert victim not in evidence["witnesses"]
    if scenario == "disk":
        assert result["directory"]["placements"]["1"] == m
    elif scenario not in ("return","meta"):
        (c.dir / "lost").rename(root)
        c.start(victim)
    c.wait()
    verify(c, result)
    after = c.status(victim)
    retained = sorted(int(g) for g,p in old["directory"]["placements"].items()
                      if victim in p["peers"].values() and g not in expected)
    assert sorted(g["group"] for g in after["groups"]) == retained
    if quorum:
        retry = sql(c, 1, "INSERT INTO ledger VALUES (4, 100)", "no-quorum")
        assert sql(c, 2, "INSERT INTO ledger VALUES (4, 100)", "no-quorum")["lsn"] == retry["lsn"]
        assert sql(c, 1, "SELECT k,v FROM ledger WHERE k=4")["rows"] == [[4,100]]
    assert sum(c.status(i)["copy"]["bytes"] for i in c.nodes) > 0
    sql(c, 1, "INSERT INTO ledger VALUES (3, 90)", "after")
    assert sql(c, 3, "SELECT k,v FROM ledger WHERE k IN (1,3) ORDER BY k")["rows"] == [[1,50],[3,90]]
    if scenario == "zone":
        assert not result["health"]["zone_degraded"]
    print("confirmed", scenario, "replaced", expected, "old node retained", [g["group"] for g in after["groups"]])
    current = list(c.nodes)
    for i in current:
        c.stop(i, kill=True)
    for i in current:
        c.start(i)
    c.wait()
    verify(c, status(c))
    assert sql(c, 3, "SELECT k,v FROM ledger WHERE k IN (1,3) ORDER BY k")["rows"] == [[1,50],[3,90]]
    if quorum:
        assert sql(c, 3, "SELECT k,v FROM ledger WHERE k=4")["rows"] == [[4,100]]
    assert status(c)["directory"]["fleet"]["repairs"] == len(expected)
    print("cold restart verified", scenario, flush=True)


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("binary")
    parser.add_argument("--mode", choices=["balanced", "strict"], default="balanced")
    parser.add_argument("--scenario", choices=["spare", "quorum", "meta-quorum", "disk", "zone", "storage", "lost", "default", "return", "retarget", "reverify", "meta"],
                        default="lost")
    args = parser.parse_args()
    size = {"spare": 3, "retarget": 5, "reverify": 5}.get(args.scenario, 4)
    c = Cluster(args.binary, n=size, groups=3, mode=args.mode)
    if args.scenario != "default":
        c.cfg["scheduling"] = {"offline_grace_ms": 4000, "recovery_bytes_per_sec": 2 << 20}
    if args.scenario == "zone":
        c.cfg["placement"] = "require_three_zones"
    if args.scenario in ("quorum", "meta-quorum"):
        c.cfg["meta"] = [1, 2, 3] if args.scenario == "meta-quorum" else [1, 2, 4]
        for g in c.cfg["streams"]:
            c.cfg["streams"][g] = [1, 2, 3] if g == "ls-0" and args.scenario == "quorum" else [1, 2, 4]
    if args.scenario in ("zone", "retarget", "reverify"):
        for g in c.cfg["streams"]:
            c.cfg["streams"][g] = [1,2,3]
    c.file.write_text(json.dumps(c.cfg, indent=2))
    c.sponsor = 1
    with c:
        permanent(c, args.scenario)


if __name__ == "__main__":
    main()
