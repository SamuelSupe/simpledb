"""Run SF1 on an offline clone with L0 backlog, a learner and live transactions.

The clone is disposable. Never start its source at the same time. Enable
simpledb::scheduling=debug for clock and scheduler latency samples.
"""

import argparse
import json
import time
from concurrent.futures import ThreadPoolExecutor
from pathlib import Path
from threading import Event

from managed_local_bench import save
from native_bench import drain
from native_cluster import Cluster
from native_scale import Ledger, add, leader, remove, status, verify
from phase5_matrix import budgets, lines, reference, usage
from phase5_protection import distribution, traces


def observe(c, out, done):
    with (out / "activity.jsonl").open("w") as f:
        while not done.is_set():
            nodes = dict(c.nodes)
            states = {i: c.status(i) for i in nodes}
            sample = {}
            for i, state in states.items():
                if not state:
                    continue
                sample[i] = {
                    "lsm": state["lsm"],
                    "copy": state["copy"],
                    "streams": state["streams"],
                    "resource": usage(nodes[i].pid),
                    "groups": state["groups"],
                }
            print(
                json.dumps({"at": time.monotonic(), "nodes": sample}, separators=(",", ":")),
                file=f,
                flush=True,
            )
            done.wait(0.35)


def report(c, out, ledger, start_us, end_us):
    samples = list(lines(out / "activity.jsonl"))
    queries = list(lines(out / "runs.jsonl"))
    previous = 0
    both = 0
    peak_debt = 0
    peak_l0 = 0
    for sample in samples:
        nodes = sample["nodes"]
        merging = any(s["running"] for n in nodes.values() for s in n["lsm"].values())
        copying = nodes.get("4", {}).get("copy", {}).get("bytes", 0)
        if (
            merging
            and copying > previous
            and any(r["sent"] <= sample["at"] < r["finished"] for r in queries)
        ):
            both += 1
        previous = max(previous, copying)
        peak_debt = max(peak_debt, sum(f["debt"] for n in nodes.values() for f in n["streams"].values()))
        peak_l0 = max([peak_l0] + [s["l0"] for n in nodes.values() for s in n["lsm"].values()])
    _, _, clocks, ticks = traces(c.dir, c.identity, start_us, end_us)
    attempts = [r for r in ledger.attempts if r[1] == "write"]
    ack = [round((r[3] - r[2]) * 1e6) for r in attempts if r[4] == "ok"]
    summary = {
        "queries": len(queries),
        "samples": len(samples),
        "joint_samples": both,
        "copy_bytes": previous,
        "peak_l0": peak_l0,
        "peak_replica_debt_bytes": peak_debt,
        "attempts": len(attempts),
        "confirmed": len(ledger.records),
        "write_ms": distribution(ack),
        "tso_ms": distribution(clocks),
        "meta_late_ms": distribution(ticks),
    }
    save(out / "pressure.json", summary)
    print("concurrent pressure", summary, flush=True)
    if not (both and ack and clocks and ticks and len(queries) == 22):
        raise AssertionError("no verified overlap between query, compaction and snapshot transfer")


def run(a):
    a.output.mkdir(parents=True, exist_ok=False)
    c = Cluster(a.exe, a.volume)
    if len(c.cfg["nodes"]) != 3:
        raise ValueError("use an offline three-node SF1 clone")
    a.partitions = len(c.cfg["streams"])
    t = reference(c, a)
    with c:
        c.sponsor = next(i for i in c.nodes if i != leader(c))
        verify(c, status(c))
        ledger = Ledger(c)
        done, started = Event(), Event()
        start = time.time_ns() // 1000
        with ThreadPoolExecutor(3) as ex:
            monitor = ex.submit(observe, c, a.output, done)
            traffic = ex.submit(ledger.write)
            try:
                analyst = ex.submit(t.run, repeats=1, start_queries=started.set)
                while not started.wait(0.15):
                    if analyst.done():
                        analyst.result()
                        raise AssertionError("queries did not start")
                result = add(c, 4, zone="az-0")
                verify(c, result)
                save(a.output / "budgets.json", budgets({k: p.pid for k, p in c.nodes.items()}))
                analyst.result()
            finally:
                ledger.quit.set()
                done.set()
                monitor.result()
                traffic.result(timeout=90)
        end = time.time_ns() // 1000
        ledger.check()
        verify(c, remove(c, 4))
        drain(c, a.output, "settled", timeout=300)
        t.audit("final")
    c.cfg["nodes"].pop()
    with c:
        verify(c, status(c))
        ledger.check()
    report(c, a.output, ledger, start, end)


if __name__ == "__main__":
    p = argparse.ArgumentParser(description=__doc__)
    p.add_argument("exe")
    p.add_argument("--volume", required=True, type=Path)
    p.add_argument("--output", required=True, type=Path)
    p.add_argument("--reference", required=True, type=Path)
    p.set_defaults(load_workers=4)
    args = p.parse_args()
    if not (args.volume / "cluster.json").is_file():
        p.error("existing SF1 volume required")
    run(args)
