"""Check fresh point reads under delayed Raft syncs on three disposable nodes.

Run via phase5_s3.py with the phase5_disk.c fixture. This is a correctness
probe, not a capacity benchmark. Each key is inserted once and only published
to readers after the synchronous SQL response has returned.
"""

import argparse
import json
import os
import threading
import time
from collections import Counter
from concurrent.futures import ThreadPoolExecutor
from contextlib import ExitStack, closing
from pathlib import Path

from native_bench import PAYLOAD, drain, metrics, percentiles, placement, request
from phase5_faults import cold, disk_cluster, events, interrupt_io, ready, save, wait_until

FLAGS = ("conditional,guarded,prepare,point,ready,lazy_refresh,seal_notify,"
         "read_reply,point_queue,ready_read_overlap")
CASES = ("leader", "one_follower", "two_followers", "meta")


def operation(client, key, write):
    if write:
        sql = f"INSERT INTO bench_read VALUES ({key},{key * 7},'{PAYLOAD}')"
    else:
        sql = f"SELECT v,padding FROM bench_read WHERE id={key}"
    kind = "write" if write else "read"
    start = time.monotonic()
    state, lsn, detail = request(client, sql, kind, [key], None)
    record = dict(op=kind, key=key, begin=start, end=time.monotonic(), state=state)
    if write:
        record.update(lsn=lsn, receipt=client.last_receipt)
    if detail:
        record["error"] = detail
    return record


def verify(c, ledger, first=0):
    with closing(c.connect()) as client:
        # Include every key, even ones outside the expected range.
        rows = client.sql("SELECT id,v,padding FROM bench_read ORDER BY id")["rows"]
        assert len(rows) == len(ledger), (len(rows), len(ledger))
        for key, row in enumerate(rows):
            assert row == [key, key * 7, PAYLOAD], (key, row)
        for entry in ledger[first:]:
            assert entry["receipt"] and entry["lsn"], entry
            client.receipt(entry["receipt"], entry["lsn"])


def sample(c, args, label):
    nodes = metrics(c, args.output, label)["nodes"]
    groups = {}
    for node in nodes:
        assert node and node["sql_ready"], node
        enabled = {name for name, on in node["optimizations"].items() if on}
        assert enabled == set(args.flags.split(",")), enabled
        for g in node["groups"]:
            assert not g["fault"] and set(g["voters"]) == {1, 2, 3}, g
            groups[g["group"], g["peer"]] = g
    assert len(groups) == 6, groups.keys()
    return groups


def run_case(c, args, case, ledger):
    layout = ready(c)
    leader = layout[2][0]
    followers = sorted(set(c.nodes) - {leader})
    targets = {"leader": [leader], "one_follower": followers[:1],
               "two_followers": followers, "meta": [layout[1][0]]}[case]
    lane = "meta" if case == "meta" else "data"
    before = sample(c, args, case + "-before")
    first = len(ledger)
    lock = threading.Lock()

    def worker(client, node, write):
        rows = []
        while time.monotonic() < deadline:
            # A single writer publishes immutable keys in order. No reader
            # may choose a key until that exact insert has been confirmed.
            with lock:
                key = len(ledger) if write else len(ledger) - 1
            entry = operation(client, key, write)
            rows.append(dict(entry, node=node))
            if entry["state"] != "ok":
                break
            if write:
                with lock:
                    ledger.append(entry)
        return rows

    with ExitStack() as clients, ThreadPoolExecutor(4) as pool:
        roles = [(leader, True)] + [(i, False) for i in sorted(c.nodes)]
        connections = [clients.enter_context(closing(c.connect(i))) for i, _ in roles]
        for conn in connections:
            conn.sock.settimeout(16)
        start = time.monotonic()
        with interrupt_io(c, targets, [lane], args.delay_ms):
            deadline = time.monotonic() + args.seconds
            jobs = [pool.submit(worker, conn, node, write)
                    for conn, (node, write) in zip(connections, roles)]
            operations = [row for job in jobs for row in job.result()]
    release = time.monotonic()
    observed = sorted(events(c, targets, start))
    save(args.output / "injections.jsonl", dict(case=case, start=start, release=release, events=observed))
    with (args.output / (case + ".jsonl")).open("x") as log:
        for op in sorted(operations, key=lambda x: x["begin"]):
            print(json.dumps(op, separators=(",", ":")), file=log)
    after = sample(c, args, case + "-after")
    injected = Counter(i for _, i, name, ms in observed if name == lane and ms == str(args.delay_ms))
    assert set(injected) == set(targets), (case, targets, injected)
    assert ready(c) == layout, ("leader or term changed during injection", case, layout)
    for op in operations:
        assert op["state"] == "ok", (case, op)
        if op["op"] == "read":
            assert ledger[op["key"]]["end"] <= op["begin"], op
    fresh = sum(op["op"] == "read" and op["key"] >= first for op in operations)
    assert fresh and len(ledger) > first, ("no concurrent read-after-write", case)
    counters = after[2, leader]["overlap"]
    delta = {k: v - before[2, leader]["overlap"][k] for k, v in counters.items()}
    assert delta["points"] > 0 and all(v >= 0 for v in delta.values()), (case, delta)
    assert delta["proved_points"] == delta["early_points"], (case, delta)
    if args.full_commit:
        assert not delta["early_hints"], delta

    # Check all replicas against a fixed frontier while background commits
    # continue. Separately wait for publication and storage debt to drain.
    through = {group: after[group, head]["committed"] for group, (head, _) in layout.items()}

    def caught_up():
        current = sample(c, args, case + "-catchup")
        return all(min(g["applied"], g["stable"]) >= through[group]
                   for (group, _), g in current.items())

    wait_until(caught_up, 30)
    catchup_ms = round(1000 * (time.monotonic() - release), 2)
    drain_s = drain(c, args.output, case + "-drain", timeout=30)
    verify(c, ledger, first)
    stats = dict(case=case, lane=lane, leaders=layout, injected=injected, fresh_reads=fresh,
                 overlap=delta, through=through, catchup_ms=catchup_ms, drain_s=drain_s)
    for kind in ("read", "write"):
        times = [(op["end"] - op["begin"]) * 1e6 for op in operations if op["op"] == kind]
        stats[kind] = dict(count=len(times), ms=percentiles(times))
    save(args.output / "cases.jsonl", stats)
    print(json.dumps(stats, separators=(",", ":")), flush=True)
    return stats


def main():
    p = argparse.ArgumentParser(description=__doc__)
    p.add_argument("exe")
    p.add_argument("--disk", type=Path, required=True)
    p.add_argument("--output", type=Path, required=True)
    p.add_argument("--seconds", type=float, default=2.5)
    p.add_argument("--delay-ms", type=int, default=12)
    p.add_argument("--full-commit", action="store_true", help="test overlap without hint reduction")
    args = p.parse_args()
    if not 0.5 <= args.seconds <= 60 or not 1 <= args.delay_ms <= 100:
        p.error("use 0.5 to 60 seconds and 1 to 100 ms per sync")
    args.output = args.output.resolve()
    args.output.mkdir(mode=0o700)
    args.mode = "balanced"
    args.flags = FLAGS + ("" if args.full_commit else ",overlap_commit_hint")
    os.environ.update(TMPDIR=str(args.output), SIMPLEDB_NATIVE_OPTIMIZATIONS=args.flags)
    c = disk_cluster(args, 1)
    # The generic fault harness forces an M log append on every timestamp.
    # Use the same native clock and single-batch settings as the mixed runs.
    os.environ["SIMPLEDB_NATIVE_BASELINE"] = "2pc"
    with c:
        with closing(c.connect()) as client:
            placement(c, client, "bench_read", [1_000_000_000], create=True)
            seed = operation(client, 0, True)
            assert seed["state"] == "ok", seed
            ledger = [seed]
        drain(c, args.output, "initial")
        results = [run_case(c, args, name, ledger) for name in CASES]
        cold_s = round(cold(c), 3)
        ready(c)
        verify(c, ledger)
        assert len({row["receipt"] for row in ledger}) == len(ledger)
        assert any(r["overlap"]["proved_points"] for r in results), "no overlapped proofs exercised"
        if not args.full_commit:
            assert any(r["overlap"]["early_hints"] for r in results), "no reduced hint exercised"
        summary = dict(flags=args.flags, delay_ms=args.delay_ms, seconds=args.seconds,
                       cluster=str(c.dir), cases=results, cold_s=cold_s,
                       verified_rows=len(ledger), verified_receipts=len(ledger))
        (args.output / "results.json").write_text(json.dumps(summary, separators=(",", ":")) + "\n")
        print(json.dumps({"cold_s": cold_s, "verified_rows_and_receipts": len(ledger)}))


if __name__ == "__main__":
    main()
