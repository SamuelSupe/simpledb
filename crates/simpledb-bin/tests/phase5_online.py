"""Measure continuous traffic while moving 12 D groups, using native_scale's ledger.

Requires five reserved server cgroups named by SIMPLEDB_TEST_CGROUP + node ID.
Cgroup CPU counters include startup and shutdown. Copy counters cover the shared
recovery rate limiter, not normal voter replication or S3 traffic.
"""

import argparse
import os
import time
from concurrent.futures import ThreadPoolExecutor
from pathlib import Path

from managed_local_bench import percentiles, save
from native_cluster import Cluster
from native_scale import Ledger, add, leader, remove, status, verify


def usage():
    cpu = rss = 0
    for i in range(1, 6):
        d = Path(os.environ["SIMPLEDB_TEST_CGROUP"] + str(i))
        pairs = dict(row.split() for row in (d / "cpu.stat").read_text().splitlines())
        cpu += int(pairs["usage_usec"])
        pairs = dict(row.split() for row in (d / "memory.stat").read_text().splitlines())
        rss += int(pairs["anon"])
    return cpu / 1e6, rss


class MeasuredCluster(Cluster):
    def __init__(self, *args, **kwargs):
        super().__init__(*args, **kwargs)
        self.copies = {}
        self.images = []

    def record(self, i):
        data = self.status(i)
        if data:
            self.copies[i] = data["copy"]
            self.images.append((time.monotonic(), i, data["groups"]))

    def stop(self, i, kill=False):
        if not kill and self.nodes[i].poll() is None:
            self.record(i)
        super().stop(i, kill)

    def snapshot(self):
        for i in self.nodes:
            self.record(i)
        return {k: sum(v[k] for v in self.copies.values()) for k in ["bytes", "queued_us"]}


def report(c, ledger, window, action, log):
    base = c.snapshot()
    old, mem = usage()
    start = time.monotonic()
    result = action()
    if result:
        verify(c, result)
    elapsed = time.monotonic() - start
    cpu, peak = usage()
    updated = c.snapshot()
    costs = {k: updated[k] - v for k, v in base.items()}
    doc = {
        "phase": window,
        "nodes": sorted(c.nodes),
        "at": start,
        "seconds": elapsed,
        "server_cpu": cpu - old,
        "anon_begin": mem,
        "anon_end": peak,
        "copy": costs,
    }
    if result:
        doc.update(
            moves=len(result["job"]["completed"]),
            job=result["job"]["request"]["job"],
            revision=result["directory"]["fleet"]["revision"],
            stop=result["job"]["stop"],
        )
    samples = [op for op in ledger.attempts if start <= op[3] < start + elapsed]
    for kind in ("write", "read"):
        attempts = [row for row in samples if row[1] == kind]
        ok = [r for r in attempts if r[4] == "ok"]
        doc[kind] = {
            "ok": len(ok),
            "unsuccessful": len(attempts) - len(ok),
            "cross": sum(r[5] > 1 for r in ok),
            "p": percentiles([round((r[3] - r[2]) * 1e6) for r in ok]),
            "qps": len(ok) / elapsed,
            "per_cpu_second": len(ok) / (cpu - old),
        }
    assert doc["write"]["ok"] > 0, doc
    log.append(doc)
    save(c.dir / "progress.json", log)
    print("window", window, round(elapsed, 2), costs, doc["write"], flush=True)


def measure(c, seconds):
    m = leader(c)
    c.sponsor = next(i for i in c.nodes if i != m)
    ledger = Ledger(c)
    verify(c, status(c))
    log = []
    with ThreadPoolExecutor(1) as executor:
        traffic = executor.submit(ledger.write)
        try:

            def steady():
                time.sleep(seconds)

            report(c, ledger, "stable-3", steady, log)
            for step, node in (("join", 4), ("join", 5), ("drain", 5), ("drain", 4)):

                def transition(name=step, n=node):
                    if name == "join":
                        return add(c, n, zone=f"az-{(n - 1) % 3}")
                    return remove(c, n)

                report(c, ledger, f"{step}-{node}", transition, log)
                report(c, ledger, f"after-{step}-{node}", steady, log)
                if traffic.done():
                    traffic.result()
        finally:
            ledger.quit.set()
            traffic.result(timeout=80)
    save(c.dir / "samples.json", c.images)
    ledger.check()
    for i in list(c.nodes):
        c.stop(i, kill=True)
    for i in (1, 2, 3):
        c.start(i)
    c.wait()
    verify(c, status(c))
    ledger.check()
    print("cold verified after online resizing", len(ledger.records), flush=True)


if __name__ == "__main__":
    p = argparse.ArgumentParser(description=__doc__)
    p.add_argument("exe")
    p.add_argument("--mode", choices=["balanced", "strict"], required=True)
    p.add_argument("--seconds", type=int, default=6)
    a = p.parse_args()
    if a.seconds < 1:
        p.error("positive window length required")
    for i in range(1, 6):
        group = Path(os.environ["SIMPLEDB_TEST_CGROUP"] + str(i))
        if (group / "cgroup.procs").read_text().strip():
            raise RuntimeError(f"busy cgroup {group}")
    with MeasuredCluster(a.exe, mode=a.mode, groups=12) as cluster:
        measure(cluster, a.seconds)
