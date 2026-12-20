"""Fault and cold-restart ledger for three disposable native Servers on Linux.

Network tests require an empty, private loopback-only network namespace and
per-process cgroups. Disk tests preload phase5_disk.c only in Server children.
Every request is externally recorded and reconciled without reissuing the write.
"""

import argparse
import hashlib
import http.client
import json
import os
import re
import signal
import subprocess
import time
from concurrent.futures import ThreadPoolExecutor
from contextlib import ExitStack, closing, contextmanager
from functools import cache
from pathlib import Path

from native_cluster import Cluster
from native_strict import wait_until

DELAYS = (350, 900, 1200, 1400, 1600, 2200, 2400)
DISK = ("follower", "leader", "majority", "shared", "meta", "full")
NETWORK = ("in", "out", "both")
PROCESS = ("freeze", "kill")
NOW = time.monotonic


def save(path, entry):
    with path.open("a") as f:
        print(json.dumps(entry, separators=(",", ":")), file=f, flush=True)


def invoke(c, node, sql, token=None, timeout=16):
    rec = {"node": node, "sql": sql, "key": token, "begin": NOW()}
    try:
        with closing(c.connect(node)) as client:
            client.sock.settimeout(timeout)
            headers = {
                "X-DB-Durability": "sync",
                "X-DB-Read-Preference": "primary",
                "Content-Type": "application/json",
            }
            if token:
                headers["Idempotency-Key"] = token
            client.request("POST", "/v1/query", json.dumps({"sql": sql}), headers)
            resp = client.getresponse()
            body = json.loads(resp.read())
            rec["http"] = resp.status
            if resp.status == 200 and not body.get("error"):
                rec.update(state="ok", lsn=body["lsn"], rows=body.get("rows") or [])
                if token:
                    assert body["rows_affected"] == 1, body
            else:
                err = body.get("error", {})
                if err.get("code") == "GENERATION_MISMATCH":
                    raise AssertionError((rec, body))
                unknown = (
                    str(err.get("code")) == "1180" or resp.getheader("x-simpledb-outcome") == "unknown"
                )
                rec.update(state="unknown" if unknown else "rejected", error=str(err)[:300])
    except (OSError, http.client.HTTPException) as ex:
        rec.update(state="unknown", error=str(ex)[:200])
    rec["end"] = NOW()
    return rec


def receipt(c, client, operation):
    raw = json.dumps([operation["sql"], [], "default", False], separators=(",", ":"))
    data = {
        "source": c.identity,
        "scope": "query",
        "key": operation["key"],
        "digest": hashlib.sha256(raw.encode()).hexdigest(),
    }
    found = client.call("/v1/recovery/lookup", data)
    if operation["state"] == "ok":
        assert found["state"] == "found" and found["source_lsn"] == operation["lsn"], (operation, found)
    if operation["state"] == "rejected":
        assert found["state"] != "found", (operation, found)
    return found["state"] == "found"


def leaders(c, witness, exclude=()):
    def check():
        s = c.status(witness)
        if not s or not s["sql_ready"]:
            return
        g = s["groups"]
        if len(g) == 2 and all(
            a["leader"] in c.nodes
            and a["leader"] not in exclude
            and set(a["voters"]) == {1, 2, 3}
            and not a["fault"]
            for a in g
        ):
            return {a["group"]: (a["leader"], a["term"]) for a in g}

    return wait_until(check, 40)


def ready(c):
    def check():
        states = [c.status(i) for i in c.nodes]
        if len(states) != 3 or any(not s or not s["sql_ready"] for s in states):
            return
        reports = []
        for s in states:
            if len(s["groups"]) != 2 or any(
                g["fault"] or g["leader"] not in c.nodes or set(g["voters"]) != {1, 2, 3}
                for g in s["groups"]
            ):
                return
            reports.append({g["group"]: (g["leader"], g["term"]) for g in s["groups"]})
        if reports[1:] == reports[:-1]:
            return reports[0]

    return wait_until(check, 45)


def recover(c, entrance, row, sql="SELECT COUNT(*) FROM t"):
    # Retry only a read. No new request can overwrite the evidence of a
    # timed-out write. Elapsed time includes retries and any election.
    def probe():
        resp = invoke(c, entrance, sql, timeout=3)
        return resp if resp["state"] == "ok" else None

    row["probe"] = wait_until(probe, 60)
    row["ready_ms"] = round((row["probe"]["end"] - row["release"]) * 1000, 2)
    row["after"] = ready(c)


def crash(c):
    for proc in c.nodes.values():
        proc.kill()
    for proc in c.nodes.values():
        proc.wait(10)
    c.nodes.clear()


def cold(c):
    crash(c)
    t = NOW()
    for node in (1, 2, 3):
        c.start(node)
    c.wait()
    return NOW() - t


def events(c, ids, since):
    for i in ids:
        file = c.dir / f"node-{i}" / "events"
        if file.exists():
            for line in file.read_text().splitlines():
                at, lane, value = line.split()
                if float(at) >= since:
                    yield (float(at), i, lane, value)


@contextmanager
def interrupt_io(c, ids, lanes, value):
    controls = []
    try:
        for i in ids:
            for lane in lanes:
                p = c.dir / f"node-{i}" / (lane + ".delay")
                with p.open("x") as handle:
                    controls.append(p)
                    handle.write(str(value))
        yield
    finally:
        for p in controls:
            p.unlink(missing_ok=True)


def insert(c, node, k):
    return dict(invoke(c, node, f"INSERT INTO t VALUES ({k},{k * 7})", f"row-{k}"), id=k)


def disk_case(c, case, delay, offset, pool):
    before = ready(c)
    head = before[2][0]
    followers = sorted(set(c.nodes) - {head})
    ids = {
        "follower": followers[:1],
        "leader": [head],
        "majority": [head, followers[0]],
        "full": [head, followers[0]],
    }.get(case, sorted(c.nodes))
    lanes = {"meta": ["meta"], "shared": ["data", "meta"]}.get(case, ["data"])
    row = {"case": case, "delay": delay, "before": before, "ids": ids, "lanes": lanes, "begin": NOW()}
    with ExitStack() as markers:
        markers.enter_context(interrupt_io(c, ids, lanes[:1], delay))
        start = NOW()
        jobs = [pool.submit(insert, c, head, offset + head)]
        if case == "shared":
            # Queue one data append before stalling the clock as well.
            # Otherwise the metadata wait can hide the data fault entirely.
            wait_until(lambda: len({i for _, i, _, _ in events(c, ids, start)}) >= 2, 5)
            markers.enter_context(interrupt_io(c, ids, lanes[1:], delay))
        jobs.extend(pool.submit(insert, c, i, offset + i) for i in followers)
        # A node on the slow path can have several serialized fsync calls.
        # Measure actual starts, and remove the marker after one bounded stall.
        until = NOW() + (0.65 if case == "full" else delay / 1000)
        time.sleep(max(0, until - NOW()))
    row["release"] = NOW()
    row["events"] = sorted(events(c, ids, row["begin"]))
    if case == "full":
        # Full storage is a fail-stop error. Recover only from the same logs.
        row["cold_s"] = cold(c)
    recover(c, followers[-1], row)
    row["operations"] = [j.result() for j in jobs]
    save(c.dir / "cases.jsonl", row)
    affected = {i for _, i, _, _ in row["events"]}
    assert affected and set(lanes) == {e[2] for e in row["events"]}, row
    if case in ("shared", "majority", "full"):
        blocked = {i for _, i, lane, _ in row["events"] if lane == "data"}
        assert len(blocked) >= 2, row
        # Earliest possible release, even if there was no fsync queue.
        bound = start + delay / 1000 if case != "full" else row["release"]
        assert not any(j["state"] == "ok" and j["end"] < bound for j in row["operations"]), row
    if case == "meta":
        assert row["before"][2] == row["after"][2], row
    print(
        case,
        delay,
        [j["state"] for j in row["operations"]],
        len(row["events"]),
        row["before"],
        row["after"],
        row["ready_ms"],
        flush=True,
    )
    return row


def check_inserts(c, rows):
    t = cold(c)
    ledger = [op for r in rows for op in r["operations"]]
    with closing(c.connect(1)) as conn:
        got = conn.sql("SELECT id,v FROM t ORDER BY id")["rows"]
        visible = [op for op in ledger if receipt(c, conn, op)]
    assert sorted([[op["id"], op["id"] * 7] for op in visible]) == got, (got, visible)
    doc = {
        "cases": len(rows),
        "cold_s": t,
        "confirmed": sum(j["state"] == "ok" for j in ledger),
        "visible": len(visible),
        "rejected": sum(j["state"] == "rejected" for j in ledger),
        "unknown": sum(j["state"] == "unknown" for j in ledger),
        "unknown_visible": sum(j["state"] == "unknown" for j in visible),
    }
    save(c.dir / "verified.jsonl", doc)
    print("verified", doc, flush=True)


def disk_cluster(a, groups):
    os.environ["SIMPLEDB_NATIVE_BASELINE"] = "2pc,clock"
    c = Cluster(a.exe, mode=a.mode, groups=groups)
    preload = a.disk.resolve(strict=True)
    c.process_wrapper = lambda i: [
        "env",
        "LD_PRELOAD=" + str(preload),
        "SIMPLEDB_TEST_DISK_ROOT=" + str(c.dir / f"node-{i}"),
    ]
    return c


def lane_failure(a):
    """Fail the shared D journal on two voters. Cover idle and queued groups."""
    c = disk_cluster(a, 3)
    with c, ThreadPoolExecutor(8) as pool:
        with closing(c.connect()) as conn:
            conn.sql(
                "CREATE TABLE t(id INT PRIMARY KEY, v INT) PARTITION BY RANGE(id) ("
                "PARTITION p0 VALUES LESS THAN (4), PARTITION p1 VALUES LESS THAN (8), "
                "PARTITION p2 VALUES LESS THAN (12))"
            )
            assert len({r[2] for r in conn.sql("SHOW PARTITIONS FROM t")["rows"]}) == 3
            conn.sql("INSERT INTO t VALUES (0,0)", "row-0")
        # Drain prior work so the first new sync failure belongs to this test.
        from native_bench import drain

        drain(c, c.dir, "lane-before")
        bad = [1, 2]
        row = {"case": "lane", "begin": NOW(), "ids": bad}

        def quarantined():
            for i in bad:
                status = c.status(i)
                if not status or not status["data_sync"]["failures"]:
                    return False
                groups = {g["group"]: g for g in status["groups"]}
                assert set(groups) == {1, 2, 3, 4}
                assert not groups[1]["fault"]
                if any(
                    not groups[g]["fault"] or groups[g]["serving"] or groups[g]["leader"] for g in (2, 3, 4)
                ):
                    return False
            return True

        with interrupt_io(c, bad, ["data"], "full"):
            jobs = [pool.submit(insert, c, k % 3 + 1, k) for k in (1, 5, 9, 2, 6, 10)]
            wait_until(quarantined, 12)
            row["isolated_ms"] = round((NOW() - row["begin"]) * 1000, 2)
        row["events"] = sorted(events(c, bad, row["begin"]))
        assert {i for _, i, lane, _ in row["events"] if lane == "data"} == set(bad), row
        # Removing ENOSPC does not authorize operations on a damaged engine.
        denied = insert(c, 3, 3)
        failed = [job.result(timeout=20) for job in jobs] + [denied]
        assert not any(op["state"] == "ok" for op in failed), failed
        assert quarantined()
        row["operations"] = failed
        save(c.dir / "cases.jsonl", row)
        row["cold_s"] = cold(c)
        with closing(c.connect()) as conn:
            visible = [op for op in failed if receipt(c, conn, op)]
            got = conn.sql("SELECT id,v FROM t ORDER BY id")["rows"]
        assert got == sorted([[0, 0]] + [[op["id"], op["id"] * 7] for op in visible]), got
        resumed = insert(c, 2, 11)
        assert resumed["state"] == "ok", resumed
        with closing(c.connect()) as conn:
            assert receipt(c, conn, resumed)
        doc = {
            "case": "lane",
            "cold_s": row["cold_s"],
            "isolated_ms": row["isolated_ms"],
            "rejected": sum(j["state"] == "rejected" for j in failed),
            "unknown": sum(j["state"] == "unknown" for j in failed),
            "unknown_visible": len(visible),
        }
        save(c.dir / "verified.jsonl", doc)
        print("verified", doc, flush=True)


def disk(a):
    c = disk_cluster(a, 1)
    with c, ThreadPoolExecutor(8) as pool:
        with closing(c.connect()) as conn:
            conn.sql("CREATE TABLE t(id INT PRIMARY KEY, v INT)")
        rows = []
        for case in a.cases:
            if case in DISK:
                for delay in ["full"] if case == "full" else a.delays:
                    rows.append(disk_case(c, case, delay, 10 * len(rows), pool))
        check_inserts(c, rows)


def nft(expression):
    return subprocess.check_output(["sudo", "-n", "nft", expression], text=True)


@contextmanager
def firewall(c):
    # Require a private, loopback-only netns and a fresh table. Never modify
    # the host's network rules or block the client, control probes or S3.
    host_net = subprocess.check_output(["sudo", "-n", "readlink", "/proc/1/ns/net"], text=True).strip()
    if os.readlink("/proc/self/ns/net") == host_net or [
        x["ifname"] for x in json.loads(subprocess.check_output(["ip", "-j", "link"]))
    ] != ["lo"]:
        raise RuntimeError("network cases require a disposable loopback-only network namespace")
    group = os.environ["SIMPLEDB_TEST_CGROUP"]
    if not re.fullmatch(r"/sys/fs/cgroup/[a-zA-Z0-9_-]+", group):
        raise ValueError(group)
    endpoints = {n["id"]: int(n["internal"].rsplit(":", 1)[1]) for n in c.cfg["nodes"]}
    all_ports = "{ " + ", ".join(map(str, endpoints.values())) + " }"
    nft("create table inet p5")
    try:
        nft("add chain inet p5 out { type filter hook output priority 0; policy accept; }")
        nft("add chain inet p5 isolate")
        for i in endpoints:
            name = Path(group + str(i)).name
            nft(
                f'add rule inet p5 out socket cgroupv2 level 1 "{name}" '
                f"tcp dport {all_ports} ct mark set {i} counter"
            )
        nft("add rule inet p5 out jump isolate")
        yield (endpoints, all_ports)
    finally:
        nft("delete table inet p5")


@contextmanager
def isolate(c, case, lost, net, row):
    if case == "kill":
        c.stop(lost, kill=True)
        try:
            yield
        finally:
            c.start(lost)
    elif case == "freeze":
        proc = c.nodes[lost]
        proc.send_signal(signal.SIGSTOP)
        try:
            yield
        finally:
            proc.send_signal(signal.SIGCONT)
    else:
        endpoints, ports = net
        victim = endpoints[lost]
        # Requests on connections dialled by a Server carry that Server's
        # conntrack mark. The response packets retain the same mark.
        drop = []
        if case in ("out", "both"):
            drop.extend([f"ct mark {lost} tcp dport {ports}", f"ct mark != 0 tcp sport {victim}"])
        if case in ("in", "both"):
            drop.extend([f"ct mark != 0 tcp dport {victim}", f"ct mark {lost} tcp sport {ports}"])
        try:
            for match in drop:
                nft("add rule inet p5 isolate " + match + " counter drop")
            yield
            report = nft("list chain inet p5 isolate")
            row["dropped"] = sum(map(int, re.findall(r"counter packets (\d+)", report)))
            assert row["dropped"] > 0, report
        finally:
            nft("flush chain inet p5 isolate")


def linear(history, final):
    # Search all real-time-consistent serializations of this small history.
    # An ambiguous increment confirmed by the cold receipt could complete
    # after its caller timed out. Reconciliation is its latest known bound.
    before = []
    for curr in history:
        before.append(
            sum(
                1 << j
                for j, other in enumerate(history)
                if other["state"] == "ok" and other["end"] < curr["begin"]
            )
        )

    @cache
    def visit(mask, value):
        if not mask:
            return () if value == final else None
        for i, op in enumerate(history):
            if not mask & (1 << i) or mask & before[i]:
                continue
            if not op["key"] and op["rows"] != [[value]]:
                continue
            suffix = visit(mask ^ (1 << i), value + int(bool(op["key"])))
            if suffix is not None:
                return (i,) + suffix
        return None

    order = visit((1 << len(history)) - 1, 0)
    assert order is not None, (history, final)
    return order


def one_partition(c, case, net, pool):
    before = ready(c)
    lost = before[2][0]
    if case == "kill" and before[1][0] != lost:
        # Elect on a majority containing the data leader. No artificial
        # threshold changes, direct role assignments or membership changes.
        for _ in range(12):
            other = before[1][0]
            with isolate(c, "freeze", other, None, {}):
                leaders(c, lost, [other])
            before = ready(c)
            lost = before[2][0]
            if before[1][0] == lost:
                break
        assert before[1][0] == lost, before
    keep = sorted(set(c.nodes) - {lost})
    name = "cnt_" + case
    read = f"SELECT v FROM {name} WHERE id=1"
    bump = f"UPDATE {name} SET v=v+1 WHERE id=1"
    with closing(c.connect()) as client:
        client.sql(f"CREATE TABLE {name}(id INT PRIMARY KEY,v INT)")
        client.sql(f"INSERT INTO {name} VALUES(1,0)", name + "-seed")
    assert ready(c) == before
    row = {"case": case, "lost": lost, "before": before, "begin": NOW()}
    ops = []

    def batch(sites, label):
        futures = []
        for i, site in enumerate(sites):
            futures.append(pool.submit(invoke, c, site, bump, f"{name}-{label}-{i}"))
            futures.append(pool.submit(invoke, c, site, read))
        return futures

    first = batch(keep, "initial")
    with isolate(c, case, lost, net, row):
        row["isolated"] = NOW()
        isolated_ops = []
        if case in NETWORK:
            isolated_ops = [
                pool.submit(invoke, c, lost, bump, name + "-minority", 4),
                pool.submit(invoke, c, lost, read, None, 4),
            ]
        row["majority"] = leaders(c, keep[0], [lost])
        assert row["majority"][2][1] > before[2][1], row
        if case == "kill":
            assert row["majority"][1][1] > before[1][1], row
        row["election_ms"] = round((NOW() - row["isolated"]) * 1000, 2)

        def majority_probe():
            op = invoke(c, keep[0], read, timeout=4)
            return op if op["state"] == "ok" else None

        ops.append(wait_until(majority_probe, 30))
        row["available_ms"] = round((NOW() - row["isolated"]) * 1000, 2)
        while_lost = [j.result() for j in batch(keep, "partition")]
        # A transaction already in flight at partition time can still hold
        # both routers' local SQL locks until its outcome deadline. Record
        # those failures. Keep the old leader isolated and require a new
        # successful increment of the same key on the majority.
        deadline = NOW() + 30
        while not any(j["key"] and j["state"] == "ok" for j in while_lost):
            if NOW() >= deadline:
                raise AssertionError(while_lost)
            time.sleep(0.2)
            while_lost.append(invoke(c, keep[0], bump, f"{name}-probe-{len(while_lost)}"))
        ops.extend(while_lost)
        row["write_available_ms"] = round(
            1000 * (min(j["end"] for j in while_lost if j["key"] and j["state"] == "ok") - row["isolated"]),
            2,
        )
        isolated = [j.result() for j in isolated_ops]
        # A read racing the cut can still hold a valid pre-cut quorum lease.
        # Keep it in the linearizability check, then probe the old leader
        # again after the new majority has acknowledged a conflicting write.
        if case in NETWORK:
            assert all(j["state"] != "ok" for j in isolated if j["key"]), isolated
            late = [
                pool.submit(invoke, c, lost, read, None, 4),
                pool.submit(invoke, c, lost, bump, name + "-after-election", 4),
            ]
            fenced = [j.result() for j in late]
            assert all(j["state"] != "ok" for j in fenced), fenced
            ops.extend(fenced)
        ops.extend(isolated)
    row["release"] = NOW()
    ops.extend(j.result() for j in first)
    recover(c, lost, row, read)
    ops.append(row["probe"])
    ops.extend(j.result() for j in batch([1, 2, 3], "healed"))
    row["operations"] = sorted(ops, key=lambda j: j["begin"])
    save(c.dir / "cases.jsonl", row)
    row["cold_s"] = cold(c)
    with closing(c.connect(1)) as client:
        valid = [
            op for op in row["operations"] if (receipt(c, client, op) if op["key"] else op["state"] == "ok")
        ]
        final = client.sql(read)["rows"][0][0]
    for i in (2, 3):
        with closing(c.connect(i)) as client:
            assert client.sql(read)["rows"] == [[final]]
    order = linear(valid, final)
    doc = {
        "case": case,
        "final": final,
        "confirmed": sum(1 for op in valid if op["key"] and op["state"] == "ok"),
        "unknown": sum(1 for op in ops if op["key"] and op["state"] == "unknown"),
        "reads": len(valid) - final,
        "order": order,
        "serialized": [valid[i]["begin"] for i in order],
        "cold_s": row["cold_s"],
    }
    assert doc["reads"] >= 3 and doc["confirmed"] >= 1, doc
    save(c.dir / "verified.jsonl", doc)
    print(
        case,
        "leader",
        lost,
        "dropped",
        row.get("dropped"),
        "election",
        row["election_ms"],
        "ready",
        row["available_ms"],
        "write",
        row["write_available_ms"],
        "verified",
        doc,
        flush=True,
    )


def processes(a):
    os.environ["SIMPLEDB_NATIVE_BASELINE"] = "2pc"
    c = Cluster(a.exe, mode=a.mode, groups=1)
    with ExitStack() as stack:
        net = stack.enter_context(firewall(c)) if set(a.cases) & set(NETWORK) else None
        stack.enter_context(c)
        pool = stack.enter_context(ThreadPoolExecutor(12))
        for case in a.cases:
            if case in NETWORK + PROCESS:
                one_partition(c, case, net, pool)


def main():
    p = argparse.ArgumentParser(description=__doc__)
    p.add_argument("exe")
    p.add_argument("--disk", type=Path)
    p.add_argument("--mode", choices=("balanced", "strict"), required=True)
    p.add_argument("--cases", nargs="+", choices=DISK + PROCESS + NETWORK + ("lane",), required=True)
    p.add_argument("--delays", nargs="+", default=DELAYS, type=int, choices=DELAYS)
    a = p.parse_args()
    if any(s in DISK + ("lane",) for s in a.cases) and not a.disk:
        p.error("--disk must point at the compiled fixture")
    if "lane" in a.cases:
        lane_failure(a)
    if any(s in DISK for s in a.cases):
        disk(a)
    if any(s in PROCESS + NETWORK for s in a.cases):
        processes(a)


if __name__ == "__main__":
    main()
